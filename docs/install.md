# Install in local PostgreSQL

Use this path if you want to run queries from your existing PostgreSQL tools. You need permission to install an extension on the **database server**. If you only have a database login, ask the administrator to install the files or [use a container](docker.md).

pg_zarr supports building against PostgreSQL 14 through 18. Use a development installation and a fresh database for this walkthrough. The current version has no SQL upgrade script. Replacing the shared library alone does not add new functions to an existing installation.

## 1. Get the source

```sh
git clone --branch dev https://github.com/HamzaMPSY/pg_zarr.git
cd pg_zarr
```

Install [Rust with rustup](https://rustup.rs/) and check that `rustc --version` reports 1.97.1 or later. You also need Python 3 for the demo, a C/C++ compiler, Make, CMake, Clang, libclang and PostgreSQL server headers. PostGIS is required for the spatial examples only.

### Debian 12 with PostgreSQL 15

```sh
sudo apt-get update
sudo apt-get install build-essential pkg-config clang libclang-dev cmake libssl-dev \
  postgresql-15 postgresql-server-dev-15 postgresql-15-postgis-3 python3
export PATH="/usr/lib/postgresql/15/bin:$PATH"
```

### macOS with Homebrew

Install the Xcode Command Line Tools with `xcode-select --install` if needed. This example selects PostgreSQL 16. If you already have PostgreSQL, use the version and paths for that installation.

```sh
brew install postgresql@16 llvm cmake
export PATH="$(brew --prefix postgresql@16)/bin:$PATH"
export LIBCLANG_PATH="$(brew --prefix llvm)/lib"
```

For spatial queries, install a PostGIS build for that same PostgreSQL major version. Check where it put `postgis.control` in the next step. Homebrew's `postgis` formula may target a different PostgreSQL version.

## 2. Check the target

Use the same terminal for all steps. The first `pg_config` in your path determines where the library goes.

```sh
command -v pg_config
pg_config --version
ls "$(pg_config --includedir-server)/postgres.h"
ls "$(pg_config --bindir)/initdb"
# Required for the spatial demo
ls "$(pg_config --sharedir)/extension/postgis.control"
```

If a file is missing, [check the installation](troubleshooting.md#postgresql-cannot-find-an-extension) before building.

## 3. Compile and install

Run Cargo as your normal user. This example keeps the pgrx configuration inside the checkout and derives the version flag from `pg_config`.

```sh
cargo install cargo-pgrx --version 0.19.2 --locked
export PGRX_HOME="$PWD/.dev/pgrx"
mkdir -p "$PGRX_HOME"
major=$(pg_config --version | awk '{print $2}' | cut -d. -f1)
cargo pgrx init "--pg$major" "$(command -v pg_config)"
cargo pgrx install --pg-config "$(command -v pg_config)" \
  --no-default-features --features "pg$major"
```

If PostgreSQL's library and extension directories belong to root, use this last command instead. The `--sudo` flag lets pgrx copy the build artifacts with elevated permissions.

```sh
cargo pgrx install --sudo --pg-config "$(command -v pg_config)" \
  --no-default-features --features "pg$major"
```

This builds a development library. Add `--release` to the install command for performance testing. The [build notes](development.md) cover CMake and macOS SDK errors.

## 4. Check the installation

Run one command as a non-root OS user. No running database or password is needed. The script creates its own cluster on a private socket and shuts it down after checking the answers.

```sh
python3 examples/run.py
# With PostGIS installed
python3 examples/run.py --spatial
```

Expect **60 cells** with a total of **3574**. The spatial check also returns **111** for a point and **122** for a nine-cell average.

## 5. Enable the extension in a database

To keep working, use a running server for the PostgreSQL installation you selected. On Debian you can use `sudo pg_ctlcluster 15 main start` if the packaged cluster is stopped. On Homebrew use `brew services start postgresql@16`.

As a PostgreSQL administrator, create a fresh database and connect. On Debian with peer authentication, run these commands as the `postgres` OS user using `sudo -u postgres` before each command.

```sh
createdb zarr_lab
psql -X -d zarr_lab
```

Run this SQL in `psql`. Skip the PostGIS line for ordinary array queries.

```sql
CREATE EXTENSION pg_zarr;
CREATE EXTENSION postgis;
SELECT extname, extversion FROM pg_extension
WHERE extname IN ('pg_zarr', 'postgis');
```

Installing the files is a server-wide step. Enabling each extension is a per-database step. Keep this session open for [the first weather query](first-query.md#run-the-sql-yourself).
