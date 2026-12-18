//! Offline recovery. Take the same directory lock as the server *before*
//! enumerating files and hold it across the entire multi-store copy.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
};

const MANIFEST: &str = ".tinyflare-snapshot.json";
const INCOMPLETE: &str = ".tinyflare-incomplete";
const STORES: [(&str, &str); 4] = [
    ("k2.sqlite", "subscriptions"),
    ("queues.sqlite", "messages"),
    ("r2.sqlite", "objects"),
    ("workers.sqlite", "versions"),
];

#[derive(clap::Subcommand)]
pub enum Command {
    /// Copy the stopped --state directory into a new snapshot directory.
    Snapshot { destination: PathBuf },
    /// Verify a snapshot and restore into a new state directory.
    Restore {
        snapshot: PathBuf,
        destination: PathBuf,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    // Directories have no digest. Never use manifest paths to write files.
    entries: BTreeMap<PathBuf, Option<String>>,
}

fn lock(dir: &Path) -> Result<File> {
    ensure!(dir.is_dir(), "Not a state directory: {}", dir.display());
    let file = File::open(dir)?;
    file.try_lock()
        .with_context(|| format!("State in use, stop Tinyflare first: {}", dir.display()))?;
    ensure!(!dir.join(INCOMPLETE).try_exists()?, "Incomplete state copy");
    Ok(file)
}

pub fn writer(dir: &Path) -> Result<File> {
    fs::create_dir_all(dir)?;
    let guard = lock(dir)?;
    ensure!(
        !dir.join(MANIFEST).try_exists()?,
        "Restore this snapshot to a new directory first"
    );
    Ok(guard)
}

fn copy_tree(from: &Path, to: &Path, root: bool) -> Result<()> {
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let name = entry.file_name();
        let kind = entry.file_type()?;
        ensure!(
            kind.is_file() || kind.is_dir(),
            "Unsupported link or special file: {}",
            entry.path().display()
        );
        if root && name == MANIFEST {
            continue;
        }
        let target = to.join(name);
        if kind.is_dir() {
            fs::create_dir(&target)?;
            copy_tree(&entry.path(), &target, false)?;
        } else {
            fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

fn inventory(base: &Path, path: &Path, manifest: &mut Manifest) -> Result<()> {
    for entry in fs::read_dir(path)? {
        let file = entry?.path();
        let digest = if file.is_dir() {
            inventory(base, &file, manifest)?;
            None
        } else {
            let mut hash = Sha256::new();
            io::copy(&mut File::open(&file)?, &mut hash)?;
            Some(hex::encode(hash.finalize()))
        };
        manifest
            .entries
            .insert(file.strip_prefix(base)?.into(), digest);
    }
    Ok(())
}

fn check_stores(dir: &Path) -> Result<()> {
    for (name, table) in STORES {
        let path = dir.join(name);
        ensure!(path.is_file(), "Missing store {name}");
        // Recover any uncheckpointed WAL on the private copy only. SQLite
        // regenerates the shared-memory index from the persistent log.
        let shm = dir.join(format!("{name}-shm"));
        if shm.is_file() {
            fs::remove_file(shm)?;
        }
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        ensure!(
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?)",
                [table],
                |row| row.get::<_, bool>(0)
            )?,
            "Unexpected store {name}"
        );
        let result: String = db.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
        ensure!(result == "ok", "Corrupt store {name}");
        db.close().map_err(|(_, e)| e)?;
    }
    Ok(())
}

impl Command {
    pub fn run(self, state: &Path) -> Result<()> {
        let (source, destination, restore) = match self {
            Self::Snapshot { destination } => (state.to_owned(), destination, false),
            Self::Restore {
                snapshot,
                destination,
            } => (snapshot, destination, true),
        };
        let _source_lock = lock(&source)?;
        let source = source.canonicalize()?;
        let parent = destination.parent().context("Missing destination parent")?;
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        }
        .canonicalize()?;
        ensure!(!parent.starts_with(&source), "Destination inside source");
        ensure!(!destination.try_exists()?, "Destination already exists");
        let manifest = source.join(MANIFEST);
        ensure!(
            manifest.try_exists()? == restore,
            "Expected {} directory",
            if restore { "snapshot" } else { "state" }
        );
        let stage = tempfile::tempdir_in(parent)?;
        let dir = stage.path();
        copy_tree(&source, dir, true)?;
        if !restore {
            check_stores(dir)?;
        }
        let mut actual = Manifest {
            version: 1,
            entries: BTreeMap::new(),
        };
        inventory(dir, dir, &mut actual)?;
        if restore {
            let expected: Manifest = serde_json::from_reader(File::open(manifest)?)?;
            ensure!(
                expected.version == actual.version,
                "Unsupported snapshot version"
            );
            ensure!(
                expected.entries == actual.entries,
                "Snapshot checksum mismatch"
            );
            check_stores(dir)?;
        } else {
            fs::write(dir.join(MANIFEST), serde_json::to_vec_pretty(&actual)?)?;
        }

        // mkdir is exclusive even if two jobs raced past the first check.
        // Leave an interrupted publication explicitly unusable.
        fs::DirBuilder::new().mode(0o700).create(&destination)?;
        let _target_lock = lock(&destination)?;
        ensure!(
            fs::read_dir(&destination)?.next().is_none(),
            "Destination in use"
        );
        let marker = destination.join(INCOMPLETE);
        File::create_new(&marker)?;
        for entry in fs::read_dir(dir)? {
            let file = entry?;
            fs::rename(file.path(), destination.join(file.file_name()))?;
        }
        fs::remove_file(marker)?;
        println!(
            "{} {}",
            if restore { "Restored" } else { "Snapshot" },
            destination.display()
        );
        Ok(())
    }
}
