// Copyright (c) 2022-2025 Niko Bonnieure, Par le Peuple, NextGraph.org developers
// All rights reserved.
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE2 or http://www.apache.org/licenses/LICENSE-2.0>
// or the MIT license <LICENSE-MIT or http://opensource.org/licenses/MIT>,
// at your option. All files in the project carrying such
// notice may not be copied, modified, or distributed except
// according to those terms.

//! User account Storage (Object Key/Col/Value Mapping)

use std::collections::hash_map::DefaultHasher;
use std::collections::BTreeSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::time::SystemTime;

use serde_bare::{from_slice, to_vec};

use ng_repo::errors::StorageError;
use ng_repo::kcv_storage::{KCVStorage, WriteTransaction};
#[allow(unused_imports)]
use ng_repo::log::*;
use ng_repo::types::UserId;

use ng_net::types::*;

pub struct Account<'a> {
    /// User ID
    id: UserId,
    storage: &'a dyn KCVStorage,
}

impl<'a> fmt::Debug for Account<'a> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Account {}", self.id)
    }
}

impl<'a> Account<'a> {
    // Account keys: PREFIX_ACCOUNT + account_id (aka user_id) + account suffix
    const PREFIX_ACCOUNT: u8 = b'a';
    /* Client keys:
     * - PREFIX_CLIENT + account_id + client_id
     * - OR PREFIX_CLIENT_PROPERTY + account_id + client_id + client prop suffix */
    const PREFIX_CLIENT: u8 = b'c';
    const PREFIX_CLIENT_PROPERTY: u8 = b'd';

    // clients' properties suffixes
    const INFO: u8 = b'i';
    const LAST_SEEN: u8 = b'l';
    //const USER_KEYS: u8 = b'k';
    // accounts' properties suffixes
    const ADMIN: u8 = b'a'; // value = boolean (admin or not)
    /* Users created by broker::server_broker::create_user are managed by the
     * broker, which stores their full creds in this key. In practice, this is
     * only used by headless mode local brokers. */
    const CREDENTIALS: u8 = b'c';
    /* Who needs the stored credentials: a BTreeSet<String>. The credentials are
     * deleted along with their last holder. Missing while credentials exist, it
     * means they are held by HOLDER_LEGACY, which is never released. */
    const CREDS_HOLDERS: u8 = b'h';
    const STATS_NET: u8 = b'n';  // value = NetStats
    const STATS_STORAGE: u8 = b's';  // value = StorageStats
    const STATS_FIRST_SEEN: u8 = b'f';  // value = i64
    const STATS_LAST_SEEN: u8 = b'l';  // value = i64

    const ALL_CLIENT_PROPERTIES: [u8; 2] = [
        Self::INFO,
        Self::LAST_SEEN,
        //Self::USER_KEYS,
    ];

    const ALL_ACCOUNT_PROPERTIES: [u8; 7] = [
        Self::ADMIN,
        Self::CREDENTIALS,
        Self::CREDS_HOLDERS,
        Self::STATS_NET,
        Self::STATS_STORAGE,
        Self::STATS_FIRST_SEEN,
        Self::STATS_LAST_SEEN,
    ];

    pub fn open(id: &UserId, storage: &'a dyn KCVStorage) -> Result<Account<'a>, StorageError> {
        let opening = Account {
            id: id.clone(),
            storage,
        };
        if !opening.exists() {
            log_err!("Account::open: no account for {}", id);
            return Err(StorageError::NotFound);
        }
        Ok(opening)
    }
    pub fn create(
        id: &UserId,
        admin: bool,
        storage: &'a dyn KCVStorage,
    ) -> Result<Account<'a>, StorageError> {
        let acc = Account {
            id: id.clone(),
            storage,
        };
        if acc.exists() {
            return Err(StorageError::AlreadyExists);
        }
        storage.put(
            Self::PREFIX_ACCOUNT,
            &to_vec(&id)?,
            Some(Self::ADMIN),
            &to_vec(&admin)?,
            &None,
        )?;
        Ok(acc)
    }

    #[allow(deprecated)]
    pub fn get_all_users(
        storage: &'a dyn KCVStorage,
        admins: Option<bool>,
        hydrated: bool,
        after_user: Option<UserId>,
        limit: Option<u32>,
    ) -> Result<Vec<ListedUser>, StorageError> {
        let prefix = Self::PREFIX_ACCOUNT;
        let key_size = to_vec(&UserId::nil())?.len();
        let start_id =
            match after_user {
                None => vec![0u8; key_size],
                Some(user_id) => to_vec(&user_id).unwrap(),
            };
        let start_key = [vec![prefix], start_id].concat();
        let mut iter = storage.iterator_from(&start_key, &None)?;
        let mut res = Vec::new();
        let mut cur_user: Option<ListedUser> = None;
        loop {
            match iter.next() {
                Some(Ok(kv)) => {
                    /* Skip after_user: */
                    let skip =
                        after_user.is_some() &&
                        kv.0.len() >= start_key.len() &&
                        &kv.0[..start_key.len()] == &start_key;
                    /* The iterator is unbounded: stop as soon as we leave the
                     * accounts. Also ignore any key that's not prefix+id+suffix. */
                    if kv.0.first() != Some(&prefix) {
                        break
                    }
                    if kv.0.len() != key_size + 2 {
                        log_debug!("Ignoring key of unexpected length {:?}", &kv.0);
                        continue
                    }
                    if skip {
                        log_debug!("Skipping over key {:?}", &kv.0);
                    } else {
                        let id: UserId = from_slice(&kv.0[1..kv.0.len()-1])?;
                        /* Maybe flush cur_user: */
                        let reset_user =
                            match &cur_user {
                                Some(user) => *user.id() != id,
                                None => true,
                            };
                        if reset_user {
                            if let Some(user) = cur_user.take() {
                                log_debug!("Flushing key {:?}", user.id());
                                res.push(user);
                                if matches!(limit, Some(l) if res.len() >= l as usize) {
                                    break
                                }
                            }
                            cur_user = Some(ListedUser::new_hydrated(id));
                        }
                        // At that point we do have a user for sure:
                        let user = cur_user.as_mut().unwrap();
                        // Now pay attention to the actual suffix to hydrate cur_user
                        let suffix = kv.0[kv.0.len() - 1];
                        log_debug!("Got suffix {suffix}");
                        match suffix {
                            Self::ADMIN =>
                                user.set_admin(from_slice(&kv.1)?),
                            Self::STATS_NET =>
                                user.set_net_stats(from_slice(&kv.1)?),
                            Self::STATS_STORAGE =>
                                user.set_storage_stats(from_slice(&kv.1)?),
                            Self::STATS_FIRST_SEEN =>
                                user.set_first_seen(from_slice(&kv.1)?),
                            Self::STATS_LAST_SEEN =>
                                user.set_last_seen(from_slice(&kv.1)?),
                            _ => (),
                        }
                    }
                },
                Some(Err(e)) => {
                    log_err!("Account:get_all_users: Cannot iterate over keys: {}", e);
                    return Err(StorageError::BackendError)
                },
                None => break,
            }
        }
        /* Flush the last user, unless we broke out on the limit (in which case
         * cur_user was already taken). */
        if let Some(user) = cur_user.take() {
            log_debug!("Flushing last key {:?}", user.id());
            res.push(user);
        }
        Ok(res.into_iter().filter_map(|x| {
            if admins == None || admins == x.is_admin() {
                Some(if hydrated { x } else { x.to_id() })
            } else {
                None
            }
        }).collect())
    }

    pub fn has_users(storage: &'a dyn KCVStorage) -> Result<bool, StorageError> {
        let size = to_vec(&UserId::nil())?.len();
        let mut res: Vec<UserId> = vec![];
        //TODO: fix this. we shouldn't have to fetch all the users to know if there is at least one user. highly inefficient. need to add a storage.has_one_key_value method
        Ok(!storage
            .get_all_keys_and_values(Self::PREFIX_ACCOUNT, size, vec![], Some(Self::ADMIN), &None)?
            .is_empty())
    }

    pub fn exists(&self) -> bool {
        self.storage
            .get(
                Self::PREFIX_ACCOUNT,
                &to_vec(&self.id).unwrap(),
                Some(Self::ADMIN),
                &None,
            )
            .is_ok()
    }
    pub fn id(&self) -> UserId {
        self.id
    }
    pub fn add_client(&self, client: &ClientId, info: &ClientInfo) -> Result<(), StorageError> {
        if !self.exists() {
            return Err(StorageError::BackendError);
        }

        let mut s = DefaultHasher::new();
        info.hash(&mut s);
        let hash = s.finish();

        let client_key = (client.clone(), hash);
        let mut client_key_ser = to_vec(&client_key)?;

        let info_ser = to_vec(info)?;

        self.storage.write_transaction(&mut |tx| {
            let mut id_and_client = to_vec(&self.id)?;
            id_and_client.append(&mut client_key_ser);
            if tx
                .has_property_value(Self::PREFIX_CLIENT, &id_and_client, None, &vec![], &None)
                .is_err()
            {
                tx.put(Self::PREFIX_CLIENT, &id_and_client, None, &vec![], &None)?;
            }
            if tx
                .has_property_value(
                    Self::PREFIX_CLIENT_PROPERTY,
                    &id_and_client,
                    Some(Self::INFO),
                    &info_ser,
                    &None,
                )
                .is_err()
            {
                tx.put(
                    Self::PREFIX_CLIENT_PROPERTY,
                    &id_and_client,
                    Some(Self::INFO),
                    &info_ser,
                    &None,
                )?;
            }
            let now = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            tx.replace(
                Self::PREFIX_CLIENT_PROPERTY,
                &id_and_client,
                Some(Self::LAST_SEEN),
                &to_vec(&now)?,
                &None,
            )?;
            Ok(())
        })
    }

    pub fn add_credentials(&self, credentials: &Credentials) -> Result<(), StorageError> {
        if !self.exists() {
            return Err(StorageError::BackendError);
        }
        self.storage.put(
            Self::PREFIX_ACCOUNT,
            &to_vec(&self.id)?,
            Some(Self::CREDENTIALS),
            &to_vec(credentials)?,
            &None,
        )
    }

    /// Holder of credentials that predate the holders set.
    const HOLDER_LEGACY: &'static str = "legacy";

    /// The holders of the stored credentials (none if there are no credentials).
    fn read_holders(&self, tx: &dyn WriteTransaction) -> Result<BTreeSet<String>, StorageError> {
        let id = to_vec(&self.id)?;
        match tx.get(Self::PREFIX_ACCOUNT, &id, Some(Self::CREDS_HOLDERS), &None) {
            Ok(ser) => Ok(from_slice(&ser)?),
            Err(StorageError::NotFound) => {
                match tx.get(Self::PREFIX_ACCOUNT, &id, Some(Self::CREDENTIALS), &None) {
                    Ok(_) => Ok(BTreeSet::from([Self::HOLDER_LEGACY.to_string()])),
                    Err(StorageError::NotFound) => Ok(BTreeSet::new()),
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Make `holder` a holder of the credentials, storing them if there are none.
    pub fn add_credentials_holder(
        &self,
        credentials: &Credentials,
        holder: &str,
    ) -> Result<(), StorageError> {
        if !self.exists() {
            return Err(StorageError::BackendError);
        }
        self.storage.write_transaction(&mut |tx| {
            let id = to_vec(&self.id)?;
            let mut holders = self.read_holders(tx)?;
            if holders.is_empty() {
                tx.put(
                    Self::PREFIX_ACCOUNT,
                    &id,
                    Some(Self::CREDENTIALS),
                    &to_vec(credentials)?,
                    &None,
                )?;
            }
            holders.insert(holder.to_string());
            tx.replace(
                Self::PREFIX_ACCOUNT,
                &id,
                Some(Self::CREDS_HOLDERS),
                &to_vec(&holders)?,
                &None,
            )
        })
    }

    /** Release `holder`, deleting the credentials if it was the last.
     * Returns the number of remaining holders (so the caller can close the associated
     * verifier). */
    pub fn remove_credentials_holder(&self, holder: &str) -> Result<usize, StorageError> {
        let mut remaining = 0;
        self.storage.write_transaction(&mut |tx| {
            let id = to_vec(&self.id)?;
            let mut holders = self.read_holders(tx)?;
            holders.remove(holder);
            remaining = holders.len();
            if holders.is_empty() {
                tx.del_all(
                    Self::PREFIX_ACCOUNT,
                    &id,
                    &[Self::CREDENTIALS, Self::CREDS_HOLDERS],
                    &None,
                )
            } else {
                tx.replace(
                    Self::PREFIX_ACCOUNT,
                    &id,
                    Some(Self::CREDS_HOLDERS),
                    &to_vec(&holders)?,
                    &None,
                )
            }
        })?;
        Ok(remaining)
    }

    pub fn get_credentials(&self) -> Result<Credentials, StorageError> {
        Ok(from_slice(&self.storage.get(
            Self::PREFIX_ACCOUNT,
            &to_vec(&self.id)?,
            Some(Self::CREDENTIALS),
            &None,
        )?)?)
    }

    // pub fn add_user_keys(
    //     &self,
    //     storage_key: &SymKey,
    //     peer_priv_key: &PrivKey,
    // ) -> Result<(), StorageError> {
    //     if !self.exists() {
    //         return Err(StorageError::BackendError);
    //     }
    //     self.storage.put(
    //         Self::PREFIX_ACCOUNT,
    //         &to_vec(&self.id)?,
    //         Some(Self::USER_KEYS),
    //         &to_vec(&(storage_key.clone(), peer_priv_key.clone()))?,
    //         &None,
    //     )
    // }

    // pub fn remove_user_keys(&self) -> Result<(), StorageError> {
    //     self.storage.del(
    //         Self::PREFIX_ACCOUNT,
    //         &to_vec(&self.id)?,
    //         Some(Self::USER_KEYS),
    //         &None,
    //     )
    // }

    // pub fn get_user_keys(&self) -> Result<(SymKey, PrivKey), StorageError> {
    //     Ok(from_slice(&self.storage.get(
    //         Self::PREFIX_ACCOUNT,
    //         &to_vec(&self.id)?,
    //         Some(Self::USER_KEYS),
    //         &None,
    //     )?)?)
    // }

    // pub fn remove_overlay(&self, overlay: &OverlayId) -> Result<(), StorageError> {
    //     self.storage.del_property_value(
    //         Self::PREFIX,
    //         &to_vec(&self.id)?,
    //         Some(Self::OVERLAY),
    //         to_vec(overlay)?,
    //     )
    // }

    // pub fn has_overlay(&self, overlay: &OverlayId) -> Result<(), StorageError> {
    //     self.storage.has_property_value(
    //         Self::PREFIX,
    //         &to_vec(&self.id)?,
    //         Some(Self::OVERLAY),
    //         to_vec(overlay)?,
    //     )
    // }

    pub fn is_admin(&self) -> Result<bool, StorageError> {
        if self
            .storage
            .has_property_value(
                Self::PREFIX_ACCOUNT,
                &to_vec(&self.id)?,
                Some(Self::ADMIN),
                &to_vec(&true)?,
                &None,
            )
            .is_ok()
        {
            return Ok(true);
        }
        Ok(false)
    }

    pub fn modify(&self, set_admin: bool) -> Result<(), StorageError> {
        self.storage.put(
            Self::PREFIX_ACCOUNT,
            &to_vec(&self.id)?,
            Some(Self::ADMIN),
            &to_vec(&set_admin)?,
            &None,
        )
    }

    pub fn del(&self) -> Result<(), StorageError> {
        self.storage.write_transaction(&mut |tx| {
            let id = to_vec(&self.id)?;
            // let mut id_and_client = to_vec(&self.id)?;
            // let client_key = (client.clone(), hash);
            // let mut client_key_ser = to_vec(&client_key)?;
            #[allow(deprecated)]
            let client_key = (ClientId::nil(), 0u64);
            let client_key_ser = to_vec(&client_key)?;
            let size = client_key_ser.len() + id.len();

            if let Ok(clients) =
                tx.get_all_keys_and_values(Self::PREFIX_CLIENT, size, id, None, &None)
            {
                for client in clients {
                    tx.del(Self::PREFIX_CLIENT, &client.0, None, &None)?;
                    tx.del_all(
                        Self::PREFIX_CLIENT_PROPERTY,
                        &client.0,
                        &Self::ALL_CLIENT_PROPERTIES,
                        &None,
                    )?;
                }
            }
            tx.del_all(
                Self::PREFIX_ACCOUNT,
                &to_vec(&self.id)?,
                &Self::ALL_ACCOUNT_PROPERTIES,
                &None)?;
            Ok(())
        })
    }

    /* Read the network stats for that user. Since it is already known that
     * the user exists (we have the Account), we can assume 0 if the key is
     * not found. */
    fn usage_stats_unwrap<T: serde::de::DeserializeOwned>(
        &self,
        ser: Result<Vec<u8>, StorageError>,
        default: T,
    ) -> Result<T, StorageError> {
        match ser {
            Ok(bytes) => from_slice(&bytes).map_err(Into::into),
            Err(StorageError::NotFound) => Ok(default),
            Err(e) => Err(e),
        }
    }

    fn usage_stats_net_unwrap(
        &self,
        ser: Result<Vec<u8>, StorageError>,
    ) -> Result<NetStats, StorageError> {
        self.usage_stats_unwrap(ser, NetStats::new())
    }

    fn usage_stats_storage_unwrap(
        &self,
        ser: Result<Vec<u8>, StorageError>,
    ) -> Result<StorageStats, StorageError> {
        self.usage_stats_unwrap(ser, StorageStats::new())
    }

    // Get net stats for that account
    fn usage_stats_net(&self) -> Result<NetStats, StorageError> {
        let id = to_vec(&self.id)?;
        let ser = self
            .storage
            .get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_NET), &None);
        Ok(self.usage_stats_net_unwrap(ser)?)
    }

    #[cfg(feature = "usage-stats")]
    pub fn usage_stats_net_add(&self, stats: &NetStats) -> Result<(), StorageError> {
        let id = to_vec(&self.id)?;
        self.storage.write_transaction(&mut |tx| {
            let ser = tx.get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_NET), &None);
            let mut current = self.usage_stats_net_unwrap(ser)?;
            current.add(stats);
            log_debug!(
                "Account::usage_stats_net_add {:#?} for {} → {:#?}",
                stats,
                self.id,
                &current
            );
            tx.put(
                Self::PREFIX_ACCOUNT,
                &id,
                Some(Self::STATS_NET),
                &to_vec(&current)?,
                &None,
            )
        })
    }

    fn usage_stats_storage(&self) -> Result<StorageStats, StorageError> {
        let id = to_vec(&self.id)?;
        let ser = self
            .storage
            .get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_STORAGE), &None);
        Ok(self.usage_stats_storage_unwrap(ser)?)
    }

    // Add this amount of bytes to the stored storage stats for this account
    #[cfg(feature = "usage-stats")]
    pub fn usage_stats_storage_add(&self, bytes: u64) -> Result<(), StorageError> {
        if bytes > 0u64 {
            let id = to_vec(&self.id)?;
            self.storage.write_transaction(&mut |tx| {
                let ser = tx.get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_STORAGE), &None);
                let mut current = self.usage_stats_storage_unwrap(ser)?;
                current.add(bytes);
                log_debug!(
                    "Account::usage_stats_storage_add {} bytes for {} → {:#?}",
                    bytes,
                    self.id,
                    &current
                );
                tx.put(
                    Self::PREFIX_ACCOUNT,
                    &id,
                    Some(Self::STATS_STORAGE),
                    &to_vec(&current)?,
                    &None,
                )
            })
        } else {
            Ok(())
        }
    }

    fn usage_stats_first_seen(&self) -> Result<i64, StorageError> {
        let id = to_vec(&self.id)?;
        let ser = self
            .storage
            .get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_FIRST_SEEN), &None);
        Ok(self.usage_stats_unwrap(ser, 0i64)?)
    }

    fn usage_stats_last_seen(&self) -> Result<i64, StorageError> {
        let id = to_vec(&self.id)?;
        let ser = self
            .storage
            .get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_LAST_SEEN), &None);
        Ok(self.usage_stats_unwrap(ser, 0i64)?)
    }

    #[cfg(feature = "usage-stats")]
    pub fn usage_stats_touch(&self) -> Result<(), StorageError> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let id = to_vec(&self.id)?;
        self.storage.write_transaction(&mut |tx| {
            let ser = tx.get(Self::PREFIX_ACCOUNT, &id, Some(Self::STATS_LAST_SEEN), &None);
            log_debug!(
                "Account::usage_stats_touch for {} → {:#?}",
                self.id,
                &now
            );
            // Create STATS_FIRST_SEEN if it does not exist yet:
            if !tx.has_property(
                Self::PREFIX_ACCOUNT,
                &id,
                Some(Self::STATS_FIRST_SEEN),
                &None,
            ) {
                tx.put(
                    Self::PREFIX_ACCOUNT,
                    &id,
                    Some(Self::STATS_FIRST_SEEN),
                    &to_vec(&now)?,
                    &None)?
            }

            // Now write STATS_LAST_SEEN:
            tx.put(
                Self::PREFIX_ACCOUNT,
                &id,
                Some(Self::STATS_LAST_SEEN),
                &to_vec(&now)?,
                &None,
            )
        })
    }

    #[cfg(feature = "usage-stats")]
    pub fn usage_stats_update(
        &self,
        net_stats: &NetStats,
        storage_bytes: u64,
    ) -> Result<(), StorageError> {
        self.usage_stats_net_add(net_stats)?;
        self.usage_stats_storage_add(storage_bytes)?;
        self.usage_stats_touch()
    }

    // Get stats for that account
    pub fn usage_stats(&self) -> Result<UsageStats, StorageError> {
        Ok(UsageStats {
            net: self.usage_stats_net()?,
            storage: self.usage_stats_storage()?,
            first_seen: self.usage_stats_first_seen()?,
            last_seen: self.usage_stats_last_seen()?,
        })
    }
}

#[cfg(test)]
mod test {

    use ng_repo::types::*;
    use ng_storage_rocksdb::kcv_storage::RocksDbKCVStorage;
    use std::fs;
    use tempfile::Builder;

    use crate::server_storage::admin::account::Account;

    #[test]
    pub fn test_account() {
        let path_str = "test-env";
        let root = Builder::new().prefix(path_str).tempdir().unwrap();
        let key: [u8; 32] = [0; 32];
        fs::create_dir_all(root.path()).unwrap();
        println!("{}", root.path().to_str().unwrap());
        let storage = RocksDbKCVStorage::open(root.path(), key).unwrap();

        let user_id = PubKey::Ed25519PubKey([1; 32]);

        let account = Account::create(&user_id, true, &storage).unwrap();
        println!("account created {}", account.id());

        let account2 = Account::open(&user_id, &storage).unwrap();
        println!("account opened {}", account2.id());

        // let client_id = PubKey::Ed25519PubKey([56; 32]);
        // let client_id_not_added = PubKey::Ed25519PubKey([57; 32]);

        // account2.add_client(&client_id).unwrap();

        // assert!(account2.is_admin().unwrap());

        // account.has_client(&client_id).unwrap();
        // assert!(account.has_client(&client_id_not_added).is_err());
    }
}
