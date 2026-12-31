"""Run demo.sql in a temporary database using the selected pg_config."""
import argparse
from pathlib import Path
import subprocess
import tempfile


def run(*args):
    subprocess.run(args, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spatial", action="store_true", help="also exercise PostGIS")
    parser.add_argument("--pg-config", default="pg_config")
    args = parser.parse_args()
    bindir = Path(subprocess.check_output([args.pg_config, "--bindir"], text=True).strip())
    repo = Path(__file__).resolve().parents[1]

    # A short, private socket directory stays within the Unix socket path limit.
    with tempfile.TemporaryDirectory(prefix="pg_zarr_", dir="/tmp") as temp:
        data = Path(temp) / "data"
        log = Path(temp) / "postgres.log"
        run(bindir / "initdb", "-D", data, "-U", "demo", "-A", "trust",
            "--locale=C", "--encoding=UTF8", "--no-sync")
        control = [bindir / "pg_ctl", "-D", data, "-w"]
        try:
            run(*control, "-l", log, "-o", f"-k {temp} -p 57415 -c listen_addresses=''", "start")
            run(bindir / "psql", "-X", "-h", temp, "-p", "57415", "-U", "demo", "-d", "postgres",
                "-v", f"fixtures={repo / 'tests' / 'fixtures'}",
                "-v", f"spatial={'on' if args.spatial else 'off'}",
                "-f", repo / "examples" / "demo.sql")
        except subprocess.CalledProcessError:
            if log.exists():
                print(log.read_text())
            raise
        finally:
            if (data / "postmaster.pid").exists():
                run(*control, "-m", "fast", "stop")


if __name__ == "__main__":
    main()
