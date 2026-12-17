use agave_geyser_plugin_interface::geyser_plugin_interface::{
    GeyserPluginError, Result as PluginResult,
};
use serde::Deserialize;
use serde_json;

use std::{fs::read_to_string, path::Path};

#[derive(Deserialize, Default, Debug)]
pub struct Config {
    //pub libpath: String,
    pub local_rpc_client: RpcClientConfig,
    pub remote_rpc_client: RpcClientConfig,
    pub cursor_file: String,

    #[serde(default)]
    pub noop: bool,

    #[serde(default)]
    pub send_processed: bool,
    #[serde(default)]
    pub log: ConfigLog,
    pub account_block_destination_file: String,
    pub block_destination_file: String,

    #[serde(default)]
    pub dev: DevelopmentConfig,

    /// Every 100 slots, with the `memory stats` log line, make mimalloc return the memory it
    /// holds but no longer uses, and log how much the process's heap changed.
    #[serde(default)]
    pub release_free_memory: bool,

    /// Take the account cache tables from the allocator, where they may land on transparent
    /// huge pages, instead of mappings that refuse them. This is the exposure to the Linux
    /// lazy-free data loss (CVE-2026-97945) the mappings avoid: only for testing, off by default.
    #[serde(default)]
    pub account_cache_huge_pages: bool,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct DevelopmentConfig {
    /// Wheter to force sending transactions even if we they we haven't yet
    /// determine the slot at which we assume we are ready to process data.
    ///
    /// This can be used against a local test validator where we know that
    /// we start from genesis and as such can't have miss any slots.
    #[serde(default)]
    pub force_send: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigLog {
    /// Log level.
    #[serde(default = "ConfigLog::default_level")]
    pub level: String,
}

impl Default for ConfigLog {
    fn default() -> Self {
        Self {
            level: Self::default_level(),
        }
    }
}

impl ConfigLog {
    fn default_level() -> String {
        "info".to_owned()
    }
}

#[derive(Deserialize, Default, Debug)]
pub struct RpcClientConfig {
    pub endpoint: String,
}

impl Config {
    fn load_from_str(config: &str) -> PluginResult<Self> {
        serde_json::from_str(config).map_err(|error| GeyserPluginError::ConfigFileReadError {
            msg: error.to_string(),
        })
    }

    pub fn load_from_file<P: AsRef<Path>>(file: P) -> PluginResult<Self> {
        let config = read_to_string(file).map_err(GeyserPluginError::ConfigFileOpenError)?;
        Self::load_from_str(&config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUIRED: &str = r#""local_rpc_client": { "endpoint": "" },
        "remote_rpc_client": { "endpoint": "" },
        "cursor_file": "",
        "account_block_destination_file": "",
        "block_destination_file": """#;

    #[test]
    fn test_account_cache_huge_pages_defaults_to_off() {
        let config = Config::load_from_str(&format!("{{ {} }}", REQUIRED)).unwrap();
        assert!(!config.account_cache_huge_pages);

        let config = Config::load_from_str(&format!(
            r#"{{ {}, "account_cache_huge_pages": true }}"#,
            REQUIRED
        ))
        .unwrap();
        assert!(config.account_cache_huge_pages);
    }

    #[test]
    fn test_release_free_memory_defaults_to_off() {
        let config = Config::load_from_str(&format!("{{ {} }}", REQUIRED)).unwrap();
        assert!(!config.release_free_memory);

        let config = Config::load_from_str(&format!(
            r#"{{ {}, "release_free_memory": true }}"#,
            REQUIRED
        ))
        .unwrap();
        assert!(config.release_free_memory);
    }
}
