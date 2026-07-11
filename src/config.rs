//! Local configuration

use std::{
    fs, io,
    ops::Deref,
    path::{Path, PathBuf},
};

use anyhow::Context as _;
use serde::de::Deserialize as _;
use simple_expand_tilde::expand_tilde;

/// Local configuration
#[derive(Debug, serde::Deserialize)]
pub(crate) struct Config {
    /// Syncthing base URL
    pub url: url::Url,
    /// Syncthing API key
    pub api_key: String,
}

/// Root local Syncthing configuration
#[derive(serde::Deserialize)]
struct SyncthingXmlConfig {
    /// "GUI" configuration part, whatever that means
    gui: SyncthingXmlConfigGui,
}

/// GUI local Syncthing configuration
#[derive(serde::Deserialize)]
struct SyncthingXmlConfigGui {
    /// Listening address
    address: String,
    /// API key
    apikey: String,
}

impl Config {
    /// Try to generate a valid default configuration from the local Syncthing configuration
    fn default_from_syncthing_config() -> anyhow::Result<Self> {
        // Read Syncthing config to get address & API key
        let xdg_dirs = xdg::BaseDirectories::with_prefix("syncthing")
            .context("Unable fo find Synthing config directory")?;
        let st_config_filepath = xdg_dirs
            .find_state_file("config.xml")
            .or_else(|| xdg_dirs.find_config_file("config.xml"))
            .context("Unable fo find Synthing config file")?;
        log::debug!("Found Syncthing config in {:?}", st_config_filepath);
        let st_config_xml = fs::read_to_string(st_config_filepath)?;
        let st_config: SyncthingXmlConfig = quick_xml::de::from_str(&st_config_xml)?;

        Ok(Self {
            url: url::Url::parse(&format!("http://{}", st_config.gui.address))?,
            api_key: st_config.gui.apikey,
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        #[expect(clippy::unwrap_used)]
        Self::default_from_syncthing_config()
            .with_context(|| {
                format!(
                    "Unable to guess {} configuration field values from Synthing config, \
                 please write a config file",
                    env!("CARGO_PKG_NAME")
                )
            })
            .unwrap()
    }
}

/// Folder hooks configurations
#[derive(Debug, serde::Deserialize)]
#[serde(from = "RawFolderConfig")]
pub(crate) struct FolderConfig {
    /// Hooks array
    pub hooks: Vec<FolderHook>,
}

/// Folder hooks configurations as deserialized, before hook indexes are assigned
#[derive(serde::Deserialize)]
struct RawFolderConfig {
    /// Hooks array
    hooks: Vec<FolderHook>,
}

impl From<RawFolderConfig> for FolderConfig {
    fn from(raw: RawFolderConfig) -> Self {
        let mut hooks = raw.hooks;
        // Assign hook indexes here so that every deserialization path gets unique
        // ones, they identify each hook at runtime
        for (index, hook) in hooks.iter_mut().enumerate() {
            hook.index = index;
        }
        Self { hooks }
    }
}

/// Path string with ~ replaced, and canonicalized
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct NormalizedPath(PathBuf);

impl<'de> serde::Deserialize<'de> for NormalizedPath {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let pb = PathBuf::deserialize(deserializer)?;
        pb.as_path().try_into().map_err(serde::de::Error::custom)
    }
}

impl TryFrom<&Path> for NormalizedPath {
    type Error = io::Error;

    fn try_from(path: &Path) -> Result<Self, Self::Error> {
        let path = expand_tilde(path)
            .ok_or_else(|| io::Error::other("User not found"))?
            .canonicalize()?;
        Ok(Self(path))
    }
}

impl Deref for NormalizedPath {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        self.0.as_path()
    }
}

/// Configuration for a folder hook
#[derive(Clone, Debug, serde::Deserialize)]
pub(crate) struct FolderHook {
    /// Absolute path of the folder
    pub folder: NormalizedPath,
    /// Event to hook
    pub event: FolderEvent,
    /// Event filter
    #[serde(default)]
    #[serde(deserialize_with = "deserialize_glob")]
    pub filter: Option<globset::GlobMatcher>,
    /// Command
    #[serde(deserialize_with = "deserialize_command")]
    pub command: Vec<String>,
    /// Allow concurrent runs for the same hook
    pub allow_concurrent: Option<bool>,
    /// Unique hook index, assigned at parse time, used to identify the hook at runtime
    #[serde(skip)]
    pub index: usize,
}

/// Deserialize filter into a glob matcher to validate glob expression
fn deserialize_glob<'de, D>(deserializer: D) -> Result<Option<globset::GlobMatcher>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<String> = Option::deserialize(deserializer)?;
    opt.map(|s| {
        globset::GlobBuilder::new(&s)
            .literal_separator(true)
            .build()
            .map(|g| g.compile_matcher())
            .map_err(serde::de::Error::custom)
    })
    .transpose()
}

/// Deserialize command string into a vec directly usable by `std::Command`
fn deserialize_command<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let s = String::deserialize(deserializer)?;
    let command = shlex::split(&s)
        .ok_or_else(|| serde::de::Error::custom(format!("Invalid command: {s:?}")))?;
    // Reject empty commands here, they would panic at hook run time
    if command.is_empty() {
        return Err(serde::de::Error::custom("Empty command"));
    }
    Ok(command)
}

/// Folder event kind
#[derive(Clone, Debug, Eq, Hash, PartialEq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FolderEvent {
    /// A whole folder has been synced down
    FolderDownSyncDone,
    /// A file has been synced down
    FileDownSyncDone,
    /// A conflict has occured locally
    FileConflict,
    /// A conflict has occured remotely
    RemoteFileConflict,
}

/// Parse local configuration
pub(crate) fn parse() -> anyhow::Result<(Config, FolderConfig)> {
    let binary_name = env!("CARGO_PKG_NAME");
    let xdg_dirs = xdg::BaseDirectories::with_prefix(binary_name)?;
    let config_filepath = xdg_dirs.find_config_file("config.toml");

    let config = if let Some(config_filepath) = config_filepath {
        log::debug!("Config filepath: {:?}", config_filepath);

        let toml_data = fs::read_to_string(config_filepath)?;
        log::trace!("Config data: {:?}", toml_data);

        toml::from_str(&toml_data)?
    } else {
        log::warn!("Unable to find config file, using default config");
        Config::default()
    };

    log::trace!("Config: {:?}", config);

    let hooks_filepath = xdg_dirs
        .find_config_file("hooks.toml")
        .ok_or_else(|| anyhow::anyhow!("Unable to find hooks file"))?;
    log::debug!("Hooks filepath: {:?}", hooks_filepath);

    let toml_data = fs::read_to_string(hooks_filepath)?;
    log::trace!("Hooks data: {:?}", toml_data);
    let hooks = toml::from_str(&toml_data)?;

    log::trace!("Hooks: {:?}", hooks);

    Ok((config, hooks))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An empty hook command must be rejected when parsing the configuration,
    /// instead of panicking when the hook runs
    #[test]
    fn empty_command_is_rejected_at_parse() {
        let toml_data = r#"
[[hooks]]
folder = "/"
event = "file_down_sync_done"
command = ""
"#;
        let err = toml::from_str::<FolderConfig>(toml_data).unwrap_err();
        assert!(err.to_string().contains("Empty command"), "{err}");
    }

    /// Control case: a valid hook parses
    #[test]
    fn valid_hook_command_parses() {
        let toml_data = r#"
[[hooks]]
folder = "/"
event = "file_down_sync_done"
command = "cmd --arg value"
"#;
        let hooks = toml::from_str::<FolderConfig>(toml_data).unwrap();
        assert_eq!(hooks.hooks.len(), 1);
        assert_eq!(
            hooks.hooks[0].command,
            vec!["cmd".to_owned(), "--arg".to_owned(), "value".to_owned()]
        );
    }

    /// Hooks get unique indexes on any deserialization path, preserved when the hook
    /// is cloned, so hook runtime identity is stable
    #[test]
    fn parsed_hooks_have_unique_stable_indexes() {
        let toml_data = r#"
[[hooks]]
folder = "/"
event = "file_down_sync_done"
command = "cmd1"

[[hooks]]
folder = "/"
event = "folder_down_sync_done"
command = "cmd2"
"#;
        let hooks = toml::from_str::<FolderConfig>(toml_data).unwrap();
        assert_eq!(hooks.hooks[0].index, 0);
        assert_eq!(hooks.hooks[1].index, 1);
        assert_eq!(hooks.hooks[1].clone().index, 1);
    }
}
