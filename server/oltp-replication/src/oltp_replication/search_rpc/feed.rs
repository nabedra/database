//! Owner: E. `Tail` over `ParticipantMachine::tail_page` and
//! `SnapshotOpen/Page/Close` over a pinned view (`store/search_image.rs`),
//! contract-w2 2.3: SearchLatest `SendPage`, `Purge`, `StartInstall` and
//! `FinishInstall` (voter side); SearchSnapshot `Forget` (the bound);
//! SearchRoute `Copy`, `InstallChildren` and `Pull`.
//!
//! Any voter serves its applied changes; it takes no barrier. The role was
//! checked in preflight; the handler checks the group, its routing epoch and
//! its quarantine before it reads. A reply is the prologue of its method in
//! the transport header, the `SearchReplyFrame` in section 0 and the vector
//! bytes in section 1.
use super::*;
use crate::oltp::{
    mvcc::{
        CanonicalJson,
        store::{
            feed::{ChangePage, ChangedRow, FeedFrom, RowChange},
            search_image::ImageOpen,
        },
    },
    pool::ByteClass,
};
use nabedra_resources::decode_budget::MAX_FIXED_COMMAND_BYTES;

/// Section 0 of a feed request: a header and a small body.
const MAX_REQUEST_BYTES: u32 = 16 << 10;

pub(super) fn plan(
    endpoint: &SearchRpcEndpoint,
    _session: &AuthenticatedSession,
    prologue: &SearchPrologue,
    default: ReceivePlan,
) -> Result<ReceivePlan, ProtocolError> {
    if endpoint.feed.is_none() {
        return Err(unsupported());
    }
    if prologue.vector_bytes != 0 || prologue.body_bytes > MAX_REQUEST_BYTES {
        return Err(invalid());
    }
    Ok(default)
}

pub(super) async fn handle(
    endpoint: &SearchRpcEndpoint,
    _session: AuthenticatedSession,
    prologue: SearchPrologue,
    sections: ChargedSections,
) -> Result<ChargedReply, ProtocolError> {
    let feed = endpoint.feed.as_ref().ok_or_else(unsupported)?;
    let local = &feed.local;
    if prologue.vector_bytes != 0 || prologue.body_bytes > MAX_REQUEST_BYTES {
        return Err(invalid());
    }
    let body = sections.section(0).ok_or_else(invalid)?;
    let header = SearchHeader::decode(&prologue, body.as_slice())?;
    let mut vectors = VectorSection::new(MAX_FIXED_COMMAND_BYTES);
    let answer = match header.method {
        SearchMethod::Tail(request) => {
            SearchAnswer::Tail(tail(endpoint, local, request, &mut vectors).await?)
        }
        SearchMethod::SnapshotOpen(request) => {
            SearchAnswer::SnapshotOpen(open(endpoint, feed, request).await?)
        }
        SearchMethod::SnapshotPage(request) => {
            let _wire = wire_charge(local, request.max_bytes)?;
            SearchAnswer::SnapshotPage(if &request.group == endpoint.group() {
                page(&feed.images, request, &mut vectors).await?
            } else {
                SnapshotPageReply::Expired
            })
        }
        SearchMethod::SnapshotClose(request) => {
            if &request.group == endpoint.group() {
                feed.images.close(&request.group, request.cursor);
            }
            SearchAnswer::SnapshotClose
        }
        _ => return Err(invalid()),
    };
    reply(
        local.resources(),
        prologue.method,
        header.call,
        answer,
        vectors,
    )
}

/// The wire copy of a page of `max_bytes`: at most its rows, vectors and keys
/// again. The page's bound is checked first, so a request cannot reserve more.
fn wire_charge(
    local: &Arc<dyn LocalReplicas>,
    max_bytes: u32,
) -> Result<crate::oltp::pool::ScratchLease, ProtocolError> {
    let max_bytes = max_bytes as usize;
    if !(64 << 10..=MAX_FIXED_COMMAND_BYTES).contains(&max_bytes) {
        return Err(invalid());
    }
    local
        .resources()
        .reserve_scratch(ByteClass::Data, 2 * max_bytes)
}
/// The local replica that serves `group` on this endpoint, if any.
fn hosted(
    endpoint: &SearchRpcEndpoint,
    local: &Arc<dyn LocalReplicas>,
    group: &GroupIdentity,
) -> Option<Arc<ParticipantHandle>> {
    if *group != endpoint.group {
        return None;
    }
    local
        .participant(group)
        .filter(|handle| handle.identity() == group)
}

async fn tail(
    endpoint: &SearchRpcEndpoint,
    local: &Arc<dyn LocalReplicas>,
    request: TailRequest,
    vectors: &mut VectorSection,
) -> Result<TailReply, ProtocolError> {
    let Some(handle) = hosted(endpoint, local, &request.group) else {
        return Ok(TailReply::NotHosted);
    };
    let from = match request.from {
        TailFrom::After(position) => FeedFrom::After(position.index),
        TailFrom::Start => FeedFrom::Start,
    };
    let _wire = wire_charge(local, request.max_bytes)?;
    let page = handle
        .tail_page_local(
            request.routing_epoch,
            from,
            request.max_entries,
            request.max_bytes as usize,
        )
        .await?;
    let page = page.payload()?;
    Ok(match &page.page {
        ChangePage::Changes { entries, through } => {
            let mut wire = Vec::new();
            wire.try_reserve(entries.len()).map_err(|_| invalid())?;
            for entry in entries {
                let mut changes = Vec::new();
                changes
                    .try_reserve(entry.changes.len())
                    .map_err(|_| invalid())?;
                for change in &entry.changes {
                    changes.push(wire_change(change, vectors)?);
                }
                wire.push(WireEntry {
                    at: entry.at,
                    changes,
                });
            }
            TailReply::Changes {
                entries: wire,
                through: *through,
                start: page.start,
                frozen_at: page.frozen_at,
            }
        }
        ChangePage::Gone {
            applied,
            purged_through,
        } => TailReply::SnapshotRequired {
            purged_through: *purged_through,
            applied: *applied,
        },
        ChangePage::Behind { applied } => TailReply::Behind { applied: *applied },
        ChangePage::Inactive => TailReply::Inactive,
        ChangePage::StaleRoute { routing_epoch } => TailReply::StaleRoute {
            routing_epoch: *routing_epoch,
        },
        ChangePage::Quarantined => TailReply::Quarantined,
    })
}
fn wire_change(
    change: &RowChange,
    vectors: &mut VectorSection,
) -> Result<WireChange, ProtocolError> {
    Ok(match change {
        RowChange::Row {
            key,
            commit_ts,
            row,
        } => WireChange::Row {
            key: key.clone(),
            commit_ts: *commit_ts,
            row: row.as_ref().map(|row| wire_row(row, vectors)).transpose()?,
        },
        RowChange::Closed { ts, unix_ms } => WireChange::Closed {
            ts: *ts,
            unix_ms: *unix_ms,
        },
        RowChange::Schema {
            epoch,
            serving,
            text,
            fenced,
        } => WireChange::Schema {
            epoch: *epoch,
            serving: serving.clone(),
            text: text.clone(),
            fenced: fenced.clone(),
        },
    })
}
/// The row as stored, its vectors' bytes as written into section 1.
fn wire_row(row: &ChangedRow, vectors: &mut VectorSection) -> Result<WireRow, ProtocolError> {
    let (blobs, source, images) = match &row.search {
        Some(image) => (
            image.blobs.clone(),
            image.source.clone(),
            &image.vectors[..],
        ),
        None => (Columns::default(), Columns::default(), &[][..]),
    };
    let mut refs = Vec::new();
    refs.try_reserve(images.len()).map_err(|_| invalid())?;
    for image in images {
        let bytes = image.value.to_bytes().ok_or_else(invalid)?;
        if bytes.len() % 4 != 0 {
            return Err(invalid());
        }
        let words: Vec<u32> = bytes
            .chunks_exact(4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .collect();
        refs.push((image.column, image.value.kind, vectors.push_u32(&words)?));
    }
    Ok(WireRow {
        value: row_json(&row.value)?,
        blobs,
        source,
        vectors: refs,
    })
}
fn row_json(value: &CanonicalJson) -> Result<RowJson, ProtocolError> {
    RawValue::from_string(value.as_str().to_owned())
        .map(RowJson)
        .map_err(|_| invalid())
}

async fn open(
    endpoint: &SearchRpcEndpoint,
    feed: &FeedState,
    request: SnapshotOpen,
) -> Result<SnapshotOpenReply, ProtocolError> {
    let Some(handle) = hosted(endpoint, &feed.local, &request.group) else {
        return Ok(SnapshotOpenReply::NotHosted);
    };
    Ok(
        match feed
            .images
            .open_local(&handle, request.routing_epoch)
            .await?
        {
            ImageOpen::Opened(head) => SnapshotOpenReply::Opened {
                cursor: head.cursor,
                at: head.at,
                bound: head.bound,
                closed_floor: head.closed_floor,
                schema: head.schema,
                frozen_at: head.frozen_at,
                idle_ms: head.idle_ms,
            },
            ImageOpen::Busy => SnapshotOpenReply::Busy,
            ImageOpen::StaleRoute { routing_epoch } => {
                SnapshotOpenReply::StaleRoute { routing_epoch }
            }
            ImageOpen::Inactive => SnapshotOpenReply::Inactive,
            ImageOpen::Quarantined => SnapshotOpenReply::Quarantined,
        },
    )
}

async fn page(
    images: &ImageCursors,
    request: SnapshotPageRequest,
    vectors: &mut VectorSection,
) -> Result<SnapshotPageReply, ProtocolError> {
    let Some(page) = images
        .page(
            &request.group,
            request.cursor,
            request.after,
            request.max_items,
            request.max_bytes as usize,
        )
        .await?
    else {
        return Ok(SnapshotPageReply::Expired);
    };
    let page = page.payload()?;
    let mut rows = Vec::new();
    rows.try_reserve(page.rows.len()).map_err(|_| invalid())?;
    for image in &page.rows {
        rows.push(WireImageRow {
            key: image.key.clone(),
            commit_ts: image.commit_ts,
            row: wire_row(&image.row, vectors)?,
        });
    }
    Ok(SnapshotPageReply::Rows {
        rows,
        next: page.next.clone(),
        done: page.done,
    })
}

/// The reply of `method`: its prologue, the frame in section 0 and the vector
/// bytes, if any, in section 1.
pub(super) fn reply(
    resources: &Arc<WorkerSharedResources>,
    method: MethodName,
    call: CallId,
    answer: SearchAnswer,
    vectors: VectorSection,
) -> Result<ChargedReply, ProtocolError> {
    let frame = resources.encode_in(
        ByteClass::Data,
        &SearchReplyFrame { call, answer },
        2 * MAX_FIXED_COMMAND_BYTES,
    )?;
    let vectors = (!vectors.is_empty())
        .then(|| resources.copy_bytes_in(ByteClass::Data, &vectors.into_bytes()))
        .transpose()?;
    let prologue = SearchPrologue {
        version: SEARCH_VERSION,
        method,
        body_bytes: u32::try_from(frame.len()).map_err(|_| invalid())?,
        vector_bytes: vectors
            .as_ref()
            .map_or(Ok(0), |bytes| u32::try_from(bytes.len()))
            .map_err(|_| invalid())?,
    };
    let header = resources.encode_in(ByteClass::Data, &prologue, MAX_PROLOGUE_BYTES)?;
    Ok(ChargedReply {
        header,
        sections: [Some(frame), vectors, None],
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oltp::{
        mvcc::{
            store::row::{RowImage, VectorImage},
            vector::VectorValue,
        },
        pool::SharedResourceConfig,
    };
    use nabedra_oltp_types::types::{Digest, Text};
    use nabedra_resources::config::WorkerResources;

    fn shared() -> Arc<WorkerSharedResources> {
        WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap()
    }
    fn group(n: u128) -> GroupIdentity {
        GroupIdentity {
            cluster_id: Uuid::from_u128(1),
            database: Text::try_from("db").unwrap(),
            group_id: Uuid::from_u128(n),
            kind: GroupKind::Data {
                table_id: Uuid::from_u128(3),
                shard_id: Uuid::from_u128(4),
            },
            group_format_version: 1,
        }
    }
    fn position(index: u64) -> AppliedPosition {
        AppliedPosition {
            term: 1,
            node_id: 1,
            index,
        }
    }
    struct Role(Option<CallerRole>);
    impl RoleCheck for Role {
        fn role(&self, _: &WorkerIdentity) -> Option<CallerRole> {
            self.0.clone()
        }
    }
    /// A worker that hosts no replica, and remembers what it was asked for.
    struct Empty(Arc<WorkerSharedResources>, std::sync::Mutex<Vec<GroupIdentity>>);
    impl LocalReplicas for Empty {
        fn participant(&self, group: &GroupIdentity) -> Option<Arc<ParticipantHandle>> {
            self.1.lock().unwrap().push(group.clone());
            None
        }
        fn resources(&self) -> &Arc<WorkerSharedResources> {
            &self.0
        }
    }
    fn session(group: &GroupIdentity) -> AuthenticatedSession {
        let identity = WorkerIdentity::from(&WorkerEnrollment {
            worker_id: Uuid::from_u128(7),
            incarnation: Uuid::from_u128(8),
            certificate_sha256: Digest::from_bytes([9; 32]),
            endpoint: Text::try_from("10.0.0.1:7000").unwrap(),
            server_name: Text::try_from("search-0").unwrap(),
            enrollment_revision: 1,
        });
        AuthenticatedSession::for_test(
            identity,
            identity,
            group.clone(),
            Purpose::SearchFeed,
            Uuid::from_u128(11),
        )
    }
    fn endpoint(
        role: Option<CallerRole>,
        shared: &Arc<WorkerSharedResources>,
    ) -> Arc<SearchRpcEndpoint> {
        SearchRpcEndpoint::serving(
            Purpose::SearchFeed,
            group(2),
            Arc::new(Role(role)),
            Arc::new(Empty(shared.clone(), Default::default())),
            ImageCursors::default(),
        )
    }
    fn prologue(method: MethodName, body_bytes: usize, vector_bytes: u32) -> Vec<u8> {
        serde_json::to_vec(&SearchPrologue {
            version: SEARCH_VERSION,
            method,
            body_bytes: body_bytes as u32,
            vector_bytes,
        })
        .unwrap()
    }
    /// One call through the endpoint as the transport makes it.
    async fn call(
        endpoint: &SearchRpcEndpoint,
        shared: &Arc<WorkerSharedResources>,
        method: SearchMethod,
    ) -> Result<SearchAnswer, ProtocolError> {
        let name = method.name();
        let body = serde_json::to_vec(&SearchHeader {
            version: SEARCH_VERSION,
            call: CallId {
                process: Uuid::from_u128(5),
                seq: 9,
            },
            deadline_ms: 1000,
            method,
        })
        .unwrap();
        let header = prologue(name, body.len(), 0);
        let session = session(&group(2));
        let plan = endpoint.preflight(&session, &header).await?;
        assert_eq!(plan.section_lengths[0], body.len() as u64);
        let sections = ChargedSections::for_test(
            shared,
            ByteClass::Data,
            [Some(shared.copy_bytes(&body).unwrap()), None, None],
            4 * body.len(),
        )
        .unwrap();
        let reply = endpoint
            .handle(session, shared.copy_bytes(&header).unwrap(), sections)
            .await?;
        let head: SearchPrologue = serde_json::from_slice(reply.header.as_slice()).unwrap();
        let frame = reply.sections[0].as_ref().unwrap();
        assert_eq!((head.method, head.body_bytes as usize), (name, frame.len()));
        let frame: SearchReplyFrame = serde_json::from_slice(frame.as_slice()).unwrap();
        assert_eq!(frame.call.seq, 9);
        Ok(frame.answer)
    }

    /// A worker that does not host the group, or hosts another generation of
    /// it, answers `NotHosted`; an unknown cursor reads `Expired`, and a close
    /// of it is idempotent.
    #[tokio::test]
    async fn vs02_not_hosted_on_a_worker_without_the_group() {
        let shared = shared();
        let local = Arc::new(Empty(shared.clone(), Default::default()));
        let endpoint = SearchRpcEndpoint::serving(
            Purpose::SearchFeed,
            group(2),
            Arc::new(Role(Some(CallerRole::Search(Text::try_from("db").unwrap())))),
            local.clone(),
            ImageCursors::default(),
        );
        let mut other = group(2);
        other.group_format_version = 2;
        for asked in [group(2), group(9), other] {
            let tail = SearchMethod::Tail(TailRequest {
                group: asked.clone(),
                routing_epoch: 1,
                assignment_epoch: 1,
                from: TailFrom::After(position(3)),
                max_entries: 8,
                max_bytes: 64 << 10,
            });
            let answer = call(&endpoint, &shared, tail).await.unwrap();
            assert_eq!(answer, SearchAnswer::Tail(TailReply::NotHosted));
            let open = SearchMethod::SnapshotOpen(SnapshotOpen {
                group: asked,
                routing_epoch: 1,
                assignment_epoch: 1,
            });
            let answer = call(&endpoint, &shared, open).await.unwrap();
            assert_eq!(
                answer,
                SearchAnswer::SnapshotOpen(SnapshotOpenReply::NotHosted)
            );
        }
        // Another group or generation is refused before any replica is read.
        assert_eq!(*local.1.lock().unwrap(), vec![group(2), group(2)]);
        let page = SearchMethod::SnapshotPage(SnapshotPageRequest {
            group: group(2),
            cursor: Uuid::from_u128(77),
            after: None,
            max_items: 8,
            max_bytes: 64 << 10,
        });
        let answer = call(&endpoint, &shared, page).await.unwrap();
        assert_eq!(
            answer,
            SearchAnswer::SnapshotPage(SnapshotPageReply::Expired)
        );
        for _ in 0..2 {
            let close = SearchMethod::SnapshotClose(SnapshotClose {
                group: group(2),
                cursor: Uuid::from_u128(77),
            });
            let answer = call(&endpoint, &shared, close).await.unwrap();
            assert_eq!(answer, SearchAnswer::SnapshotClose);
        }
        // A page bound out of range is refused before anything is reserved.
        for max_bytes in [0, 1 << 10, u32::MAX] {
            let page = SearchMethod::SnapshotPage(SnapshotPageRequest {
                group: group(2),
                cursor: Uuid::from_u128(77),
                after: None,
                max_items: 8,
                max_bytes,
            });
            let refused = call(&endpoint, &shared, page).await.err().unwrap();
            assert_eq!(refused.code, ErrorCode::ValidationError, "{max_bytes}");
        }
    }

    /// The role is checked before the payload; a feed request carries no
    /// vectors and a small body; an endpoint without replicas serves nothing.
    #[tokio::test]
    async fn vs11_the_feed_checks_the_role_before_the_payload() {
        let shared = shared();
        let session = session(&group(2));
        for role in [
            None,
            Some(CallerRole::Search(Text::try_from("other").unwrap())),
            Some(CallerRole::Api(Text::try_from("db").unwrap())),
        ] {
            let refused = endpoint(role, &shared)
                .preflight(&session, &prologue(MethodName::Tail, 1 << 30, 1 << 30))
                .await
                .err()
                .unwrap();
            assert_eq!(refused.code, ErrorCode::Unauthorized);
        }
        let endpoint = endpoint(Some(CallerRole::Worker), &shared);
        for (body, vectors) in [(64, 4), (17 << 10, 0)] {
            for method in [
                MethodName::Tail,
                MethodName::SnapshotOpen,
                MethodName::SnapshotPage,
                MethodName::SnapshotClose,
            ] {
                let refused = endpoint
                    .preflight(&session, &prologue(method, body, vectors))
                    .await
                    .err()
                    .unwrap();
                assert_eq!(refused.code, ErrorCode::ValidationError, "{method:?}");
            }
        }
        // A body that is not the prologue's method is refused, not served.
        let body = serde_json::to_vec(&SearchHeader {
            version: SEARCH_VERSION,
            call: CallId {
                process: Uuid::nil(),
                seq: 1,
            },
            deadline_ms: 1,
            method: SearchMethod::Ping,
        })
        .unwrap();
        let sections = ChargedSections::for_test(
            &shared,
            ByteClass::Data,
            [Some(shared.copy_bytes(&body).unwrap()), None, None],
            4096,
        )
        .unwrap();
        let header = prologue(MethodName::Tail, body.len(), 0);
        let refused = endpoint
            .handle(
                self::session(&group(2)),
                shared.copy_bytes(&header).unwrap(),
                sections,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(refused.code, ErrorCode::ValidationError);
        let bare = SearchRpcEndpoint::new(
            Purpose::SearchFeed,
            group(2),
            Arc::new(Role(Some(CallerRole::Worker))),
        );
        let refused = bare
            .preflight(&session, &prologue(MethodName::Tail, 64, 0))
            .await
            .err()
            .unwrap();
        assert_eq!(refused.code, ErrorCode::UnsupportedOperation);
    }

    /// A row travels as stored: its JSON, its blobs and sources, and each
    /// vector's bytes as written in section 1 (contract-w2 2.7).
    #[test]
    fn vs16_a_row_travels_with_its_vector_bytes_as_written() {
        let shared = shared();
        let dense: Vec<u8> = [1.5f32, -0.0, f32::MIN_POSITIVE]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let sparse: Vec<u8> = [7u32, 9]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .chain([0.25f32, 4.0].iter().flat_map(|v| v.to_le_bytes()))
            .collect();
        let at = CommitTs::new(5).unwrap();
        let blobs = Columns([(1, at), (3, at)].into_iter().collect());
        let source = Columns([(2, at)].into_iter().collect());
        let row = ChangedRow {
            value: CanonicalJson::from_serializable(
                &shared,
                &serde_json::json!({"id": 1, "body": "é"}),
                1 << 20,
            )
            .unwrap(),
            search: Some(Box::new(RowImage {
                blobs: blobs.clone(),
                vectors: vec![
                    VectorImage {
                        column: 1,
                        value: VectorValue::new(&shared, VectorKind::Dense, &dense).unwrap(),
                    },
                    VectorImage {
                        column: 3,
                        value: VectorValue::new(&shared, VectorKind::Sparse, &sparse).unwrap(),
                    },
                ],
                source: source.clone(),
                records: Vec::new(),
            })),
        };
        let mut section = VectorSection::new(1 << 20);
        let wire = wire_row(&row, &mut section).unwrap();
        assert_eq!((wire.blobs, wire.source), (blobs, source));
        assert_eq!(wire.value.0.get(), row.value.as_str());
        let bytes = section.into_bytes();
        let [(1, VectorKind::Dense, a), (3, VectorKind::Sparse, b)] = wire.vectors[..] else {
            panic!("{:?}", wire.vectors)
        };
        assert_eq!(a.bytes(&bytes).unwrap(), &dense[..]);
        assert_eq!(b.bytes(&bytes).unwrap(), &sparse[..]);
        let plain = ChangedRow {
            search: None,
            ..row
        };
        let wire = wire_row(&plain, &mut VectorSection::new(0)).unwrap();
        assert!(wire.vectors.is_empty() && wire.blobs.is_empty());
    }
}
