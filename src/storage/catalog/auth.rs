use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use crate::common::error::{Result, TaibaiError};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PermissionType {
    All,
    Select,
    Insert,
    Update,
    Delete,
    Create,
    Drop,
    Alter,
    Truncate,
    Subscribe,
    /// Read the replication event stream (REPL_HELLO on a primary).
    Replication,
}

#[cfg(test)]
#[path = "auth_test.rs"]
mod tests;

impl PermissionType {
    pub fn as_str(&self) -> &'static str {
        match self {
            PermissionType::All => "ALL",
            PermissionType::Select => "SELECT",
            PermissionType::Insert => "INSERT",
            PermissionType::Update => "UPDATE",
            PermissionType::Delete => "DELETE",
            PermissionType::Create => "CREATE",
            PermissionType::Drop => "DROP",
            PermissionType::Alter => "ALTER",
            PermissionType::Truncate => "TRUNCATE",
            PermissionType::Subscribe => "SUBSCRIBE",
            PermissionType::Replication => "REPLICATION",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Permission {
    pub permission_type: PermissionType,
    pub object_type: PermissionObjectType,
    pub object_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PermissionObjectType {
    Global,
    Database,
    Table,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserInfo {
    pub name: String,
    pub password_hash: String,
    pub roles: Vec<String>,
    pub permissions: Vec<Permission>,
    pub created_at: i64,
    #[serde(default)]
    pub account_locked: bool,
}

impl UserInfo {
    pub fn new(name: &str, password: &str) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let password_hash = hash_password(password);
        Self {
            name: name.to_string(),
            password_hash,
            roles: Vec::new(),
            permissions: Vec::new(),
            created_at: now,
            account_locked: false,
        }
    }

    /// Verify a candidate password against the stored hash. Both the current
    /// Argon2id format and the legacy unsalted SipHash format (auth.json
    /// files written before the upgrade) are accepted; legacy hashes are
    /// transparently rehashed by `AuthManager::authenticate` on the next
    /// successful login.
    pub fn verify_password(&self, password: &str) -> bool {
        if self.password_hash_is_legacy() {
            // Legacy: unsalted 64-bit SipHash — fast by design, so the
            // comparison is not secret-dependent in any meaningful window.
            self.password_hash == legacy_hash_password(password)
        } else {
            use argon2::password_hash::PasswordVerifier;
            use argon2::Argon2;
            match argon2::password_hash::PasswordHash::new(&self.password_hash) {
                Ok(parsed) => Argon2::default()
                    .verify_password(password.as_bytes(), &parsed)
                    .is_ok(),
                Err(_) => false,
            }
        }
    }

    /// True when the stored hash predates the Argon2id upgrade and should be
    /// rehashed after the next successful verification.
    pub fn password_hash_is_legacy(&self) -> bool {
        !self.password_hash.starts_with("$argon2")
    }

    pub fn upgrade_password_hash(&mut self, password: &str) {
        self.password_hash = hash_password(password);
    }

    pub fn has_permission(
        &self,
        perm_type: PermissionType,
        object_type: PermissionObjectType,
        object_name: &str,
    ) -> bool {
        self.permissions.iter().any(|p| {
            permission_type_matches(&p.permission_type, &perm_type)
                && permission_object_matches(p, &object_type, object_name)
        }) || self.roles.iter().any(|_role_name| false)
    }
}

/// SHOW USER 输出用的用户摘要：只带展示字段，不含密码哈希与权限明细。
#[derive(Debug, Clone)]
pub struct UserSummary {
    pub name: String,
    pub account_locked: bool,
    pub created_at: i64,
}

fn is_admin_name(name: &str) -> bool {
    // Case-insensitive compare without allocating a lowercased copy; this
    // runs on every permission check of every statement.
    name.eq_ignore_ascii_case("root")
        || name.eq_ignore_ascii_case("admin")
        || name.eq_ignore_ascii_case("administrator")
}

fn permission_type_matches(granted: &PermissionType, requested: &PermissionType) -> bool {
    *granted == PermissionType::All || granted == requested
}

fn permission_object_matches(
    permission: &Permission,
    requested_type: &PermissionObjectType,
    requested_name: &str,
) -> bool {
    if permission.object_type == PermissionObjectType::Global {
        return true;
    }

    match (&permission.object_type, requested_type) {
        (PermissionObjectType::Database, PermissionObjectType::Database) => {
            permission.object_name == requested_name || permission.object_name == "*"
        }
        (PermissionObjectType::Database, PermissionObjectType::Table) => {
            permission.object_name == "*"
                || requested_name
                    .strip_prefix(&format!("{}.", permission.object_name))
                    .is_some()
        }
        (PermissionObjectType::Table, PermissionObjectType::Table) => {
            permission.object_name == requested_name
                || permission.object_name == "*"
                || permission
                    .object_name
                    .strip_suffix(".*")
                    .map(|db| requested_name.starts_with(&format!("{}.", db)))
                    .unwrap_or(false)
        }
        (PermissionObjectType::Table, PermissionObjectType::Database) => {
            permission.object_name == format!("{}.*", requested_name)
        }
        _ => false,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoleInfo {
    pub name: String,
    pub permissions: Vec<Permission>,
    pub created_at: i64,
}

impl RoleInfo {
    pub fn new(name: &str) -> Self {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        Self {
            name: name.to_string(),
            permissions: Vec::new(),
            created_at: now,
        }
    }
}

/// Hash a password with Argon2id (random salt, PHC string format), the only
/// format new credentials get. A hashing failure is a hard bug (parameters or
/// RNG broken) and fails loudly instead of silently storing something weaker.
fn hash_password(password: &str) -> String {
    use argon2::password_hash::SaltString;
    use argon2::{Argon2, PasswordHasher};
    let salt = SaltString::generate(&mut rand_core::OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .expect("argon2 password hashing failed")
}

/// The pre-upgrade scheme: unsalted 64-bit SipHash. Only used to verify
/// legacy credentials during migration; never used for new hashes.
fn legacy_hash_password(password: &str) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    password.hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthStore {
    pub users: HashMap<String, UserInfo>,
    pub roles: HashMap<String, RoleInfo>,
}

impl Default for AuthStore {
    fn default() -> Self {
        Self::new()
    }
}

impl AuthStore {
    pub fn new() -> Self {
        let mut store = Self {
            users: HashMap::new(),
            roles: HashMap::new(),
        };
        let root = UserInfo::new("root", "taibai");
        store.users.insert("root".to_string(), root);
        store
    }

    pub fn load_or_create(path: &Path) -> Result<Self> {
        if path.exists() {
            let data = fs::read_to_string(path)
                .map_err(|e| TaibaiError::Storage(format!("failed to read auth.json: {}", e)))?;
            let store: AuthStore = serde_json::from_str(&data)
                .map_err(|e| TaibaiError::Storage(format!("failed to parse auth.json: {}", e)))?;
            Ok(store)
        } else {
            let store = AuthStore::new();
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(|e| {
                    TaibaiError::Storage(format!("failed to create auth dir: {}", e))
                })?;
            }
            store.save(path)?;
            Ok(store)
        }
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| TaibaiError::Storage(format!("failed to create auth dir: {}", e)))?;
        }
        let data = serde_json::to_string_pretty(self)
            .map_err(|e| TaibaiError::Storage(format!("failed to serialize auth: {}", e)))?;
        // Single-handle write + fsync before rename — same torn-rename
        // protection as the catalog (and the read-only-sync Windows trap).
        let tmp_path = path.with_extension("json.tmp");
        use std::io::Write as _;
        let mut tmp = fs::File::create(&tmp_path)
            .map_err(|e| TaibaiError::Storage(format!("failed to create auth.json.tmp: {}", e)))?;
        tmp.write_all(data.as_bytes())
            .map_err(|e| TaibaiError::Storage(format!("failed to write auth.json.tmp: {}", e)))?;
        tmp.sync_all()
            .map_err(|e| TaibaiError::Storage(format!("failed to fsync auth.json.tmp: {}", e)))?;
        drop(tmp);
        fs::rename(&tmp_path, path)
            .map_err(|e| TaibaiError::Storage(format!("failed to rename auth.json: {}", e)))?;
        Ok(())
    }

    pub fn create_user(&mut self, name: &str, password: &str) -> Result<()> {
        if self.users.contains_key(name) {
            return Err(TaibaiError::Sql(format!("user '{}' already exists", name)));
        }
        let user = UserInfo::new(name, password);
        self.users.insert(name.to_string(), user);
        Ok(())
    }

    pub fn drop_user(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if self.users.remove(name).is_none() && !if_exists {
            return Err(TaibaiError::Sql(format!("user '{}' does not exist", name)));
        }
        Ok(())
    }

    pub fn create_role(&mut self, name: &str) -> Result<()> {
        if self.roles.contains_key(name) {
            return Err(TaibaiError::Sql(format!("role '{}' already exists", name)));
        }
        let role = RoleInfo::new(name);
        self.roles.insert(name.to_string(), role);
        Ok(())
    }

    pub fn drop_role(&mut self, name: &str, if_exists: bool) -> Result<()> {
        if self.roles.remove(name).is_none() && !if_exists {
            return Err(TaibaiError::Sql(format!("role '{}' does not exist", name)));
        }
        Ok(())
    }

    pub fn grant_permission(&mut self, target: &str, permissions: Vec<Permission>) -> Result<()> {
        // GRANT 是幂等操作：重复授予同一条权限不应产生多条记录，
        // 否则 SHOW GRANTS 会把同一条 GRANT 渲染成多行。
        if let Some(user) = self.users.get_mut(target) {
            for perm in permissions {
                if !user.permissions.contains(&perm) {
                    user.permissions.push(perm);
                }
            }
        } else if let Some(role) = self.roles.get_mut(target) {
            for perm in permissions {
                if !role.permissions.contains(&perm) {
                    role.permissions.push(perm);
                }
            }
        } else {
            return Err(TaibaiError::Sql(format!(
                "user or role '{}' does not exist",
                target
            )));
        }
        Ok(())
    }

    pub fn revoke_permission(
        &mut self,
        target: &str,
        permissions: &[PermissionType],
        object: Option<&str>,
    ) -> Result<()> {
        let is_user = self.users.contains_key(target);
        let is_role = self.roles.contains_key(target);

        if !is_user && !is_role {
            return Err(TaibaiError::Sql(format!(
                "user or role '{}' does not exist",
                target
            )));
        }

        if is_user {
            let user = self.users.get_mut(target).unwrap();
            user.permissions.retain(|p| {
                let type_match = permissions.contains(&p.permission_type);
                let object_match = object.is_none_or(|obj| p.object_name == obj);
                !(type_match && object_match)
            });
        }
        if is_role {
            let role = self.roles.get_mut(target).unwrap();
            role.permissions.retain(|p| {
                let type_match = permissions.contains(&p.permission_type);
                let object_match = object.is_none_or(|obj| p.object_name == obj);
                !(type_match && object_match)
            });
        }
        Ok(())
    }

    pub fn get_user(&self, name: &str) -> Option<&UserInfo> {
        self.users.get(name)
    }

    pub fn get_user_mut(&mut self, name: &str) -> Option<&mut UserInfo> {
        self.users.get_mut(name)
    }

    pub fn is_admin_user(&self, name: &str) -> bool {
        if is_admin_name(name) {
            return true;
        }
        let Some(user) = self.users.get(name) else {
            return false;
        };
        user.roles.iter().any(|role| is_admin_name(role))
            || user.permissions.iter().any(|p| {
                p.permission_type == PermissionType::All
                    && p.object_type == PermissionObjectType::Global
            })
    }

    pub fn has_permission(
        &self,
        username: &str,
        perm_type: PermissionType,
        object_type: PermissionObjectType,
        object_name: &str,
    ) -> bool {
        if self.is_admin_user(username) {
            return true;
        }
        let Some(user) = self.users.get(username) else {
            return false;
        };

        if user.permissions.iter().any(|p| {
            permission_type_matches(&p.permission_type, &perm_type)
                && permission_object_matches(p, &object_type, object_name)
        }) {
            return true;
        }

        user.roles.iter().any(|role_name| {
            self.roles
                .get(role_name)
                .map(|role| {
                    role.permissions.iter().any(|p| {
                        permission_type_matches(&p.permission_type, &perm_type)
                            && permission_object_matches(p, &object_type, object_name)
                    })
                })
                .unwrap_or(false)
        })
    }

    pub fn alter_user_password(&mut self, name: &str, password: &str) -> Result<()> {
        if let Some(user) = self.users.get_mut(name) {
            user.password_hash = hash_password(password);
            Ok(())
        } else {
            Err(TaibaiError::Sql(format!("user '{}' does not exist", name)))
        }
    }

    pub fn lock_user(&mut self, name: &str) -> Result<()> {
        if let Some(user) = self.users.get_mut(name) {
            user.account_locked = true;
            Ok(())
        } else {
            Err(TaibaiError::Sql(format!("user '{}' does not exist", name)))
        }
    }

    pub fn unlock_user(&mut self, name: &str) -> Result<()> {
        if let Some(user) = self.users.get_mut(name) {
            user.account_locked = false;
            Ok(())
        } else {
            Err(TaibaiError::Sql(format!("user '{}' does not exist", name)))
        }
    }

    /// SHOW USER 用的用户摘要列表，按用户名排序保证输出稳定。
    pub fn list_user_details(&self) -> Vec<UserSummary> {
        let mut users: Vec<UserSummary> = self
            .users
            .values()
            .map(|u| UserSummary {
                name: u.name.clone(),
                account_locked: u.account_locked,
                created_at: u.created_at,
            })
            .collect();
        users.sort_by(|a, b| a.name.cmp(&b.name));
        users
    }

    pub fn list_roles(&self) -> Vec<String> {
        self.roles.keys().cloned().collect()
    }

    pub fn show_grants(&self, name: &str) -> Vec<String> {
        let Some(user) = self.users.get(name) else {
            return Vec::new();
        };
        // 历史版本不去重地累加 GRANT，老实例的 auth.json 里可能已经存了
        // 重复的 Permission；输出时按顺序去重，避免把同一条授权显示多遍。
        let mut grants: Vec<String> = Vec::with_capacity(user.permissions.len());
        for p in &user.permissions {
            let grant = format!(
                "GRANT {} ON {} TO {}",
                p.permission_type.as_str(),
                p.object_name,
                name
            );
            if !grants.contains(&grant) {
                grants.push(grant);
            }
        }
        grants
    }
}

pub struct AuthManager {
    store: RwLock<AuthStore>,
    path: std::path::PathBuf,
}

impl AuthManager {
    pub fn new(data_dir: &Path) -> Result<Self> {
        let auth_path = data_dir.join("meta").join("auth.json");
        let store = AuthStore::load_or_create(&auth_path)?;
        Ok(Self {
            store: RwLock::new(store),
            path: auth_path,
        })
    }

    /// Standby replication apply: re-read the auth store from a snapshot
    /// that the applier already wrote to `path`.
    pub fn reload(&self) -> Result<()> {
        let store = AuthStore::load_or_create(&self.path)?;
        *self.store.write().unwrap() = store;
        Ok(())
    }

    pub fn create_user(&self, name: &str, password: &str) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.create_user(name, password)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn drop_user(&self, name: &str, if_exists: bool) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.drop_user(name, if_exists)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn create_role(&self, name: &str) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.create_role(name)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn drop_role(&self, name: &str, if_exists: bool) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.drop_role(name, if_exists)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn grant(&self, target: &str, permissions: Vec<Permission>) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.grant_permission(target, permissions)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn revoke(
        &self,
        target: &str,
        permissions: &[PermissionType],
        object: Option<&str>,
    ) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.revoke_permission(target, permissions, object)?;
        store.save(&self.path)?;
        Ok(())
    }

    /// Verify a login. A successful login against a legacy (pre-Argon2id)
    /// credential transparently rehashes the password with the current scheme
    /// and persists the upgraded hash, so existing auth.json files migrate
    /// without a reset.
    pub fn authenticate(&self, username: &str, password: &str) -> Result<bool> {
        {
            let store = self.store.read().unwrap();
            if store.users.is_empty() {
                return Ok(true);
            }
            match store.get_user(username) {
                Some(user) => {
                    if user.account_locked {
                        return Ok(false);
                    }
                    if !user.password_hash_is_legacy() {
                        return Ok(user.verify_password(password));
                    }
                }
                None => return Ok(false),
            }
        }
        // Legacy credential: re-verify under the write lock, then upgrade.
        let mut store = self.store.write().unwrap();
        let Some(user) = store.get_user_mut(username) else {
            return Ok(false);
        };
        if user.account_locked || !user.verify_password(password) {
            return Ok(false);
        }
        if user.password_hash_is_legacy() {
            user.upgrade_password_hash(password);
            store.save(&self.path)?;
        }
        Ok(true)
    }

    pub fn check_permission(
        &self,
        username: &str,
        perm_type: PermissionType,
        object_type: PermissionObjectType,
        object_name: &str,
    ) -> bool {
        let store = self.store.read().unwrap();
        store.has_permission(username, perm_type, object_type, object_name)
    }

    pub fn alter_user_password(&self, name: &str, password: &str) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.alter_user_password(name, password)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn lock_user(&self, name: &str) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.lock_user(name)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn unlock_user(&self, name: &str) -> Result<()> {
        let mut store = self.store.write().unwrap();
        store.unlock_user(name)?;
        store.save(&self.path)?;
        Ok(())
    }

    pub fn list_user_details(&self) -> Vec<UserSummary> {
        let store = self.store.read().unwrap();
        store.list_user_details()
    }

    pub fn list_roles(&self) -> Vec<String> {
        let store = self.store.read().unwrap();
        store.list_roles()
    }

    pub fn show_grants(&self, name: &str) -> Vec<String> {
        let store = self.store.read().unwrap();
        store.show_grants(name)
    }

    pub fn is_locked(&self, name: &str) -> bool {
        let store = self.store.read().unwrap();
        store
            .get_user(name)
            .map(|u| u.account_locked)
            .unwrap_or(false)
    }
}
