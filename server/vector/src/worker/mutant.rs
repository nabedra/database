//! Test switches that put a design bug of the worker side of `specs/vector` back (contract-w2 1.1 W
//! lists them). Product builds have none.

#[cfg(test)]
thread_local! {
    pub static MUTANT: std::cell::Cell<&'static str> = const { std::cell::Cell::new("none") };
}

#[cfg(test)]
pub fn mutant(name: &str) -> bool {
    MUTANT.with(|m| m.get() == name)
}

#[cfg(not(test))]
#[inline(always)]
pub fn mutant(_name: &str) -> bool {
    false
}
