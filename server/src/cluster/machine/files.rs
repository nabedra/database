//! The three files of a machine, side by side: the configuration, the tokens of the database and
//! the key of the machine.
use super::{Failure, Outcome};
use crate::{
    cluster::configuration::{Storage as Options, Template},
    cluster::startup_material::composition::{
        ApiPrepared, HttpMaterial, OwnSettings, StartupError, machine,
    },
    storage::{RuntimeStore, Storage},
};
use nabedra_rt::time;
use serde_json::{Map, Value};
use std::{
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

pub(super) struct Files {
    pub(super) config: PathBuf,
    pub(super) auth: PathBuf,
    pub(super) key: PathBuf,
}

/// Settings of one machine, which another one makes for itself.
const OWN: [&str; 2] = ["address", "tls"];

impl Files {
    pub(super) fn new(config: &Path) -> Outcome<Self> {
        let config = std::path::absolute(config)
            .map_err(|error| Failure(format!("Cannot find {}: {error}.", config.display())))?;
        Ok(Self {
            auth: config.with_extension("auth.json"),
            key: config.with_extension("key"),
            config,
        })
    }

    pub(super) fn read_config(&self) -> Outcome<Option<Vec<u8>>> {
        match fs::read(&self.config) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Failure(format!(
                "Cannot read {}: {error}.",
                self.config.display()
            ))),
        }
    }

    pub(super) fn config(&self) -> Outcome<Vec<u8>> {
        self.read_config()?.ok_or_else(|| {
            Failure(format!(
                "There is no {}. Make a new database with nabedra database init, or add this \
                 machine to one: run nabedra database invite on a machine of it.",
                self.config.display()
            ))
        })
    }

    /// The configuration with the material it names, and the settings that are this machine's own.
    pub(super) fn prepare(&self) -> Outcome<(ApiPrepared, OwnSettings)> {
        let bytes = self.config()?;
        machine(&self.config, &bytes, deadline()).map_err(|_| self.unusable())
    }

    fn unusable(&self) -> Failure {
        Failure(format!(
            "{} or a file it names is not usable. nabedra database doctor --config {} says more.",
            self.config.display(),
            self.config.display()
        ))
    }
}

fn deadline() -> std::time::Instant {
    time::now_std() + Duration::from_secs(30)
}

/// The bucket of a configuration.
pub(super) async fn storage(
    template: &Template,
    material: &HttpMaterial,
) -> Outcome<Arc<Storage<RuntimeStore>>> {
    let store = material.store().await.map_err(|error| match error {
        StartupError::StorageUnavailable => Failure(format!(
            "Cannot reach {}. Check the network and the credentials of this machine.",
            place(template)
        )),
        _ => Failure::new("The storage in the configuration is not usable."),
    })?;
    Ok(Arc::new(Storage::new(store, material.namespace().clone())))
}

/// The storage of a database as a person writes it.
pub(super) fn place(template: &Template) -> String {
    match &template.storage {
        Options::S3(options) => format!("s3://{}/{}", options.bucket, options.namespace),
        Options::Http(options) => format!("{}/{}", options.base_url, options.namespace),
    }
}

fn object(bytes: &[u8]) -> Outcome<Map<String, Value>> {
    serde_json::from_slice(bytes).map_err(|_| Failure::new("The configuration is not valid JSON."))
}

/// What another machine needs of this configuration.
pub(super) fn shared(config: &[u8]) -> Outcome<Value> {
    let mut config = object(config)?;
    for name in OWN {
        config.remove(name);
    }
    Ok(Value::Object(config))
}

/// The configuration of a machine that joins, from what the other machine sent.
pub(super) fn own(shared: Value, set: &[(&str, Value)]) -> Outcome<Vec<u8>> {
    let Value::Object(mut config) = shared else {
        return Err(Failure::new("The other machine sent no configuration."));
    };
    config.insert("tls".into(), Value::Null);
    for name in ["advertise_url", "api_urls"] {
        if let Some(url) = config.get_mut(name) {
            plain(url);
        }
    }
    for (name, value) in set {
        config.insert((*name).into(), value.clone());
    }
    let mut bytes =
        serde_json::to_vec_pretty(&config).map_err(|_| Failure::new("Invalid configuration."))?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Without a certificate these URLs, which only programs on the machine use, are plain HTTP.
fn plain(url: &mut Value) {
    match url {
        Value::String(text) => {
            if let Some(rest) = text.strip_prefix("https://") {
                *text = format!("http://{rest}");
            }
        }
        Value::Array(urls) => urls.iter_mut().for_each(plain),
        _ => {}
    }
}

pub(super) fn write_new(path: &Path, bytes: &[u8]) -> Outcome<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        })
        .map_err(|error| {
            Failure(format!(
                "Cannot write {}: {error}. The directory keeps the machine's key between starts, \
                 so it has to be writable and belong to this machine alone.",
                path.display()
            ))
        })
}
