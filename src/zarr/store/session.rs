//! One exclusively checked-out anonymous HTTPS transport per backend.
//! Retain its runtime with the client, never a scan, permission or object.
use std::cell::Cell;
use std::time::{Duration, Instant};

use super::{
    CreateRuntimeError, ForeignServer, HTTPS_REUSE_OPTION, HttpBackend, ZarrFdwResult, ZarrStore,
    boolean_option, pg_sys, require_option, validate_server_owner, validate_store_options,
};

pub(super) const IDLE_LIMIT: Duration = Duration::from_secs(15);
const MAX_AGE: Duration = Duration::from_secs(60);

thread_local! {
    static IDLE: Cell<Option<ZarrStore>> = const { Cell::new(None) };
}

#[derive(PartialEq, Eq)]
struct Key {
    database: pg_sys::Oid,
    authenticated: pg_sys::Oid,
    session: pg_sys::Oid,
    role: pg_sys::Oid,
    server: pg_sys::Oid,
    owner: pg_sys::Oid,
    root: String,
    http2: bool,
    limits: (usize, usize, usize),
}

pub(super) struct Reuse {
    key: Key,
    created: Instant,
    returned: Instant,
}

impl Reuse {
    fn matches(&self, key: &Key, now: Instant) -> bool {
        self.key == *key
            && now.duration_since(self.created) < MAX_AGE
            && now.duration_since(self.returned) < IDLE_LIMIT
    }
}

impl ZarrStore {
    /// Remove the idle entry before authorization. A rejected call drops it
    /// unused. Never borrow the slot across a PostgreSQL or runtime call.
    pub(crate) fn take_idle() -> Option<Self> {
        IDLE.take()
    }

    pub(crate) fn new_zonal(
        server: &ForeignServer,
        http2: bool,
        limits: (usize, usize, usize),
        idle: Option<Self>,
    ) -> ZarrFdwResult<Self> {
        if !boolean_option(&server.options, HTTPS_REUSE_OPTION)? {
            return Self::new(server);
        }
        let kind = validate_store_options(&server.options)?;
        let owner = validate_server_owner(kind, server.server_oid)?;
        // Run only on the PostgreSQL foreground thread. Bypass reuse for
        // definer and restricted execution, including a local identity change.
        let mut role = pg_sys::Oid::INVALID;
        let mut context = 0;
        unsafe { pg_sys::GetUserIdAndSecContext(&mut role, &mut context) };
        if context != 0 || role != unsafe { pg_sys::GetOuterUserId() } {
            return Self::new(server);
        }
        let key = Key {
            database: unsafe { pg_sys::MyDatabaseId },
            authenticated: unsafe { pg_sys::GetAuthenticatedUserId() },
            session: unsafe { pg_sys::GetSessionUserId() },
            role,
            server: server.server_oid,
            owner,
            root: require_option("store_url", &server.options)?.to_string(),
            http2,
            limits,
        };
        Self::checkout(key, idle)
    }

    fn checkout(key: Key, idle: Option<Self>) -> ZarrFdwResult<Self> {
        let now = Instant::now();
        if let Some(store) = idle
            && store
                .reuse
                .as_ref()
                .is_some_and(|slot| slot.matches(&key, now))
        {
            return Ok(store);
        }
        // Only block_on drives these tasks. Check wall-clock age above even
        // when the runtime's idle timers have not been polled between queries.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .thread_keep_alive(Duration::from_millis(250))
            .build()
            .map_err(CreateRuntimeError::FailedToCreateAsyncRuntime)?;
        let backend = HttpBackend::reusable(&key.root, key.http2, key.limits.0)?;
        Ok(Self {
            rt,
            backend: Box::new(backend),
            reuse: Some(Reuse {
                key,
                created: now,
                returned: now,
            }),
        })
    }

    /// Only after a successful visit and end_scan. Errors leave no transport
    /// in the slot and a later query starts with a clean client.
    pub(crate) fn return_idle(mut self) {
        if let Some(slot) = self.reuse.as_mut() {
            slot.returned = Instant::now();
            if slot.returned.duration_since(slot.created) < MAX_AGE {
                drop(IDLE.replace(Some(self)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> Key {
        Key {
            database: pg_sys::Oid::from_u32(1),
            authenticated: pg_sys::Oid::from_u32(2),
            session: pg_sys::Oid::from_u32(3),
            role: pg_sys::Oid::from_u32(4),
            server: pg_sys::Oid::from_u32(5),
            owner: pg_sys::Oid::from_u32(6),
            root: "https://example.test/data".into(),
            http2: true,
            limits: (4, 4194304, 0),
        }
    }

    #[test]
    fn match_requires_fresh_transport_and_exact_context() {
        let created = Instant::now();
        let mut slot = Reuse {
            key: key(),
            created,
            returned: created,
        };
        assert!(slot.matches(&key(), created));
        assert!(!slot.matches(&key(), created + IDLE_LIMIT));
        slot.returned = created + MAX_AGE - Duration::from_secs(1);
        assert!(!slot.matches(&key(), created + MAX_AGE));
        let other = pg_sys::Oid::from_u32(10);
        for changed in [
            Key {
                database: other,
                ..key()
            },
            Key {
                authenticated: other,
                ..key()
            },
            Key {
                session: other,
                ..key()
            },
            Key {
                role: other,
                ..key()
            },
            Key {
                server: other,
                ..key()
            },
            Key {
                owner: other,
                ..key()
            },
            Key {
                root: "https://example.test/other".into(),
                ..key()
            },
            Key {
                http2: false,
                ..key()
            },
            Key {
                limits: (1, 4194304, 0),
                ..key()
            },
        ] {
            assert!(!slot.matches(&changed, slot.returned));
        }
    }

    #[test]
    fn exclusive_checkout_requires_explicit_success_to_retain() {
        let fresh = ZarrStore::checkout(key(), None).unwrap();
        let created = fresh.reuse.as_ref().unwrap().created;
        fresh.return_idle();
        let idle = ZarrStore::take_idle().unwrap();
        assert!(ZarrStore::take_idle().is_none());
        let warm = ZarrStore::checkout(key(), Some(idle)).unwrap();
        assert_eq!(warm.reuse.as_ref().unwrap().created, created);
        drop(warm);
        assert!(ZarrStore::take_idle().is_none());
    }
}
