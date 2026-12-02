/* Service plugins store information about each users: the user-state (ServicePluginUserState),
 * which is a pair holding:
 * - the nuri of the settings document for that user;
 * - some optional opaque value that makes sense only to the plugin and that ngd makes on attempt
 *   to interpret.
 * The key for that user-state value is composed of:
 * - 'S' (uppercase, distinct from the lowercase 's' used for the service plugin themselves);
 * - blake3 of the service name;
 * - activation flag '1' (activated) or '0' (deactivated);
 * - status 'D' (dirty), 'K' (acknowledged), 'E' (established) or 'X' (failed), see
 *   ServiceUserStatus;
 * - the user_id.
 * The status makes it possible to quickly scoop up all states needing attention for a given
 * service (comes handy during plugin startup). */
use serde_bare::{from_slice, to_vec};
use ng_repo::errors::StorageError;
use ng_repo::kcv_storage::{KCVStorage, ReadTransaction, WriteTransaction};
use ng_repo::log::*;
use ng_repo::object::{USER_ID_SIZE, BLAKE3_HASH_SIZE};
use ng_repo::types::UserId;
use ng_net::app_protocol::{HydratedUserState, ServiceUserStatus, UserState};

/// Storage of the user states:
pub struct UserStates;

impl UserStates {
    const PREFIX: u8 = b'S';
    const KEY_LEN: usize = BLAKE3_HASH_SIZE + 1 + 1 + USER_ID_SIZE; // Plus the prefix
    const ACTIVATED: u8 = b'1';
    const DEACTIVATED: u8 = b'0';
    const STATUSES: [ServiceUserStatus; 4] = [
        ServiceUserStatus::Dirty,
        ServiceUserStatus::Acknowledged,
        ServiceUserStatus::Established,
        ServiceUserStatus::Failed,
    ];

    fn activated_to_byte(activated: bool) -> u8 {
        if activated { Self::ACTIVATED } else { Self::DEACTIVATED }
    }

    fn status_to_byte(status: ServiceUserStatus) -> u8 {
        match status {
            ServiceUserStatus::Dirty => b'D',
            ServiceUserStatus::Acknowledged => b'K',
            ServiceUserStatus::Established => b'E',
            ServiceUserStatus::Failed => b'X',
        }
    }

    // Returns the key without the PREFIX
    fn key(
        service_name: &String,
        user_id: &UserId,
        activated: bool,
        status: ServiceUserStatus,
    ) -> Vec<u8> {
        let mut v = Vec::with_capacity(Self::KEY_LEN);
        v.extend_from_slice(blake3::hash(service_name.as_bytes()).as_bytes());
        v.push(Self::activated_to_byte(activated));
        v.push(Self::status_to_byte(status));
        v.extend_from_slice(&to_vec(user_id).unwrap());
        v
    }

    /// Retrieve the HydratedUserState for a given service_name and UserId.
    /// Works on the storage itself as well as within a transaction.
    pub fn find<T: ReadTransaction + ?Sized>(
        tx: &T,
        service_name: &String,
        user_id: &UserId,
    ) -> Result<HydratedUserState, StorageError> {
        for activated in [false, true] {
            for status in Self::STATUSES {
                let k = Self::key(service_name, user_id, activated, status);
                match tx.get(Self::PREFIX, &k, None, &None) {
                    Ok(v) => {
                        return Ok(HydratedUserState { activated, status, content: from_slice(&v)? });
                    }
                    Err(StorageError::NotFound) => (),
                    Err(e) => return Err(e),
                }
            }
        }
        log_debug!("UserStates.find: no key for service {}, user {}", service_name, user_id);
        Err(StorageError::NotFound)
    }

    /** Change the key of a value */
    fn change_key(
        tx: &dyn WriteTransaction,
        old_key: &Vec<u8>,
        new_key: &Vec<u8>,
    ) -> Result<(), StorageError> {
        let v = tx.get(Self::PREFIX, old_key, None, &None)?;
        tx.put(Self::PREFIX, new_key, None, &v, &None)?;
        tx.del(Self::PREFIX, old_key, None, &None)
    }

    /** Set the activated bit, returning the previous user state.
     * Err out if the key does not exist. */
    pub fn set_activated(
        storage: &dyn KCVStorage,
        service_name: &String,
        user_id: &UserId,
        activated: bool,
    ) -> Result<HydratedUserState, StorageError> {
        let mut previous = None;
        storage.write_transaction(&mut |tx| {
            let user_state = Self::find(tx, service_name, user_id)?;
            if user_state.activated == activated {
                log_warn!("service_plugin_users: set_activated: \
                    user-state for service {}, user {}, is already {}",
                    service_name, user_id,
                    if activated { "activated" } else { "deactivated" });
            } else {
                let old_key =
                    Self::key(service_name, user_id, user_state.activated, user_state.status);
                let new_key =
                    Self::key(service_name, user_id, activated, ServiceUserStatus::Dirty);
                Self::change_key(tx, &old_key, &new_key)?;
            }
            previous = Some(user_state);
            Ok(())
        })?;
        previous.ok_or(StorageError::NotFound)
    }

    /** Flag as dirty the state of an activated user.
     * Err out if there is no such state. */
    pub fn set_dirty(
        storage: &dyn KCVStorage,
        service_name: &String,
        user_id: &UserId,
    ) -> Result<(), StorageError> {
        storage.write_transaction(&mut |tx| {
            let user_state = Self::find(tx, service_name, user_id)?;
            if !user_state.activated {
                return Err(StorageError::NotFound);
            }
            if user_state.status != ServiceUserStatus::Dirty {
                let old_key = Self::key(service_name, user_id, true, user_state.status);
                let new_key = Self::key(service_name, user_id, true, ServiceUserStatus::Dirty);
                Self::change_key(tx, &old_key, &new_key)?;
            }
            Ok(())
        })
    }

    /** Set the status, and the plugin state if given, on behalf of the plugin.
     * A dirty state can only be acknowledged, so that any change since last
     * acknowledgment force the plugin to restart service establishment.
     * Returns false if refused for that reason.
     * Err out if there is no such state. */
    pub fn set_status(
        storage: &dyn KCVStorage,
        service_name: &String,
        user_id: &UserId,
        status: ServiceUserStatus,
        plugin_state: Option<&Vec<u8>>,
    ) -> Result<bool, StorageError> {
        let mut done = false;
        storage.write_transaction(&mut |tx| {
            let mut user_state = Self::find(tx, service_name, user_id)?;
            done = user_state.status != ServiceUserStatus::Dirty
                || status == ServiceUserStatus::Acknowledged;
            if !done {
                return Ok(());
            }
            let activated = user_state.activated;
            let old_key = Self::key(service_name, user_id, activated, user_state.status);
            if let Some(plugin_state) = plugin_state {
                user_state.content.plugin_state = plugin_state.clone();
                tx.put(Self::PREFIX, &old_key, None, &to_vec(&user_state.content)?, &None)?;
            }
            if status != user_state.status {
                let new_key = Self::key(service_name, user_id, activated, status);
                Self::change_key(tx, &old_key, &new_key)?;
            }
            Ok(())
        })?;
        Ok(done)
    }

    /** The users of that service whose state is pending: Dirty (settings was
     * edited) or Acknowledged (it was working on it, and may have been interrupted),
     * activated or not. */
    pub fn list_pending(
        storage: &dyn KCVStorage,
        service_name: &String,
    ) -> Result<Vec<UserId>, StorageError> {
        let mut users = vec![];
        for activated in [true, false] {
            for status in [ServiceUserStatus::Dirty, ServiceUserStatus::Acknowledged] {
                let mut key_prefix = blake3::hash(service_name.as_bytes()).as_bytes().to_vec();
                key_prefix.push(Self::activated_to_byte(activated));
                key_prefix.push(Self::status_to_byte(status));
                for (key, _) in
                    storage.get_all_keys_and_values(Self::PREFIX, Self::KEY_LEN, key_prefix, None, &None)?
                {
                    // The user id ends the key:
                    let id = key.get(key.len().saturating_sub(USER_ID_SIZE)..).ok_or(StorageError::InvalidValue)?;
                    users.push(from_slice(id)?);
                }
            }
        }
        Ok(users)
    }

    /** Delete the user state of that user for that service, if any.
     * Returns whether there was one. */
    pub fn delete(
        storage: &dyn KCVStorage,
        service_name: &String,
        user_id: &UserId,
    ) -> Result<bool, StorageError> {
        let mut deleted = false;
        storage.write_transaction(&mut |tx| match Self::find(tx, service_name, user_id) {
            Ok(user_state) => {
                let k = Self::key(service_name, user_id, user_state.activated, user_state.status);
                deleted = true;
                tx.del(Self::PREFIX, &k, None, &None)
            }
            Err(StorageError::NotFound) => Ok(()),
            Err(e) => Err(e),
        })?;
        Ok(deleted)
    }

    /** Create a new user state (activated, dirty).
     * Fails if there is already one, which should not happen unless the same
     * user activates the same service very quickly. */
    pub fn create(
        storage: &dyn KCVStorage,
        service_name: &String,
        user_id: &UserId,
        settings_nuri: &String,
    ) -> Result<HydratedUserState, StorageError> {
        let user_state = UserState {
            settings_nuri: settings_nuri.clone(),
            plugin_state: Vec::<u8>::new(),
        };
        let v = to_vec(&user_state)?;
        storage.write_transaction(&mut |tx| {
            if Self::find(tx, service_name, user_id).is_ok() {
                log_err!("UserStates: create: user state already exist for service {service_name} and user {user_id}");
                return Err(StorageError::AlreadyExists);
            }
            let k = Self::key(service_name, user_id, true, ServiceUserStatus::Dirty);
            tx.put(Self::PREFIX, &k, None, &v, &None)
        })?;
        Ok(HydratedUserState {
            activated: true,
            status: ServiceUserStatus::Dirty,
            content: user_state,
        })
    }
}
