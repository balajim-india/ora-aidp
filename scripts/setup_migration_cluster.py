#!/usr/bin/env python3
"""
Setup Migration Cluster
========================
Deploys migration dependencies to a dedicated AIDP compute cluster:
1. Copies baseline JARs to /Workspace/migration-dependencies/jars/
2. Writes default_requirements.txt (migration-tool pip deps)
3. Copies JARs to /aidp/libraries/java/jars/ (Spark classpath)
4. Installs pip packages

Per-job JARs and per-job pip packages are handled elsewhere:
  - Per-job JARs: attached by dbx_export at cluster-provision time (reads the
    source DBX job's cluster spec).
  - Per-job pip: dynamically discovered by cluster_lifecycle.py and appended
    to <job_output_path>/job_requirements.txt at migrate time.

Uses the AIDP executor to run commands on the cluster.

Usage:
    python3 setup_migration_cluster.py [--cluster <id>]
"""

import asyncio
import os
import sys
import argparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from aidp_executor import AIDPSession, format_outputs

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


REQUIREMENTS_TXT = """anthropic
oci
websocket-client
requests
nbformat

# --- pinned for PyArrow-based .toPandas() (numpy/pyarrow/pandas triad) ---
# aidp_compat's safe_toPandas relies on this alignment; changing versions
# risks a numpy _ARRAY_API import error at runtime.
numpy==1.26.4
pyarrow==12.0.1
pandas==2.2.3"""

# Baseline JARs (generic Spark deps, not customer-specific).
# Source path on workspace -> destination name.
JARS = [
    ("/Workspace/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar", "hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar"),
    ("/Workspace/jars/scala-logging_2.12-3.9.5.jar", "scala-logging_2.12-3.9.5.jar"),
]


async def run_step(session, description, code, timeout=300):
    """Run a step and print result."""
    print(f"\n--- {description} ---")
    result = await session.execute(code, timeout=timeout)
    output = format_outputs(result.get("outputs", []))
    status = result.get("status", "error")
    if output:
        # Truncate long output
        display = output[:2000]
        if len(output) > 2000:
            display += f"\n... ({len(output)} chars)"
        print(display)
    if status != "ok":
        print(f"[{status}]")
    return status == "ok"


async def main():
    parser = argparse.ArgumentParser(description="Setup migration cluster")
    parser.add_argument("--cluster", required=True,
                        help="AIDP cluster ID (required — no default)")
    parser.add_argument("--profile", default="NAVI")
    parser.add_argument("--skip-jars", action="store_true", help="Skip JAR copy step")
    parser.add_argument("--skip-pip", action="store_true", help="Skip pip install step")
    args = parser.parse_args()

    print("=" * 60)
    print("AIDP Migration Cluster Setup")
    print("=" * 60)
    print(f"Cluster: {args.cluster}")

    session = AIDPSession(cluster_id=args.cluster, oci_profile=args.profile)
    await session.connect()

    try:
        # Step 1: Create migration-dependencies folder structure
        await run_step(session, "Create folder structure", """
import os
os.makedirs('/Workspace/migration-dependencies/jars', exist_ok=True)
print('Folder structure ready')
print('Writable:', os.access('/aidp/libraries/java/jars', os.W_OK))
""")

        # Step 2: Write default_requirements.txt
        await run_step(session, "Write default_requirements.txt", f"""
with open('/Workspace/migration-dependencies/default_requirements.txt', 'w') as f:
    f.write('''{REQUIREMENTS_TXT}''')
print('default_requirements.txt written')
""")

        # Step 3: Copy JARs one at a time (to avoid timeouts on large files)
        if not args.skip_jars:
            # Copy all JARs in one execution to minimize session overhead,
            # but with sleeps between copies to let the filesystem sync
            await run_step(session, "Copy all JARs to workspace and classpath", """
import shutil, os, time

jars = [
    ('/Workspace/jars/hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar', 'hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar'),
    ('/Workspace/spade_assembly_1_5_5-b5620.jar', 'spade_assembly_1_5_5-b5620.jar'),
    ('/Workspace/UPI_FL_JAR/featurelibrary-1.7.7-assembly.jar', 'featurelibrary-1.7.7-assembly.jar'),
    ('/Workspace/UPI_FL_JAR/upifeatures-1.0.1-assembly.jar', 'upifeatures-1.0.1-assembly.jar'),
    ('/Workspace/sms_parser_assembly.jar', 'sms_parser_assembly.jar'),
    ('/Workspace/Databricks Jars/Production Jar/uw-ds-decryptor-1.0-SNAPSHOT-all.jar', 'uw-ds-decryptor-1.0-SNAPSHOT-all.jar'),
    ('/Workspace/Databricks Jars/Production Jar/Spark Decrypt UDF 1.0.2 Final.jar', 'Spark_Decrypt_UDF_1.0.2_Final.jar'),
    ('/Workspace/jars/scala-logging_2.12-3.9.5.jar', 'scala-logging_2.12-3.9.5.jar'),
]

ws_dir = '/Workspace/migration-dependencies/jars'
cp_dir = '/aidp/libraries/java/jars'

for src, name in jars:
    if not os.path.exists(src):
        print(f'MISSING: {src}')
        continue

    src_size = os.path.getsize(src)

    # Copy to workspace migration-dependencies
    ws_dst = os.path.join(ws_dir, name)
    try:
        shutil.copy2(src, ws_dst)
        print(f'Copied to workspace: {name} ({src_size:,} bytes)')
    except Exception as e:
        print(f'Workspace copy failed for {name}: {e}')

    # Copy to Spark classpath
    cp_dst = os.path.join(cp_dir, name)
    try:
        shutil.copy2(src, cp_dst)
        print(f'Copied to classpath: {name}')
    except Exception as e:
        print(f'Classpath copy failed for {name}: {e}')

    # Let filesystem sync before next copy
    time.sleep(5)

print()
print('All copies issued. Filesystem will sync in the background.')
""", timeout=600)  # 10 min timeout for all JAR copies

            print("\n  JARs copied. Filesystem needs time to sync.")
            print("  Run with --skip-jars --skip-pip later to verify.")

        # Step 4: Install pip packages
        if not args.skip_pip:
            await run_step(session, "Install pip packages", """
import subprocess, sys
result = subprocess.run(
    [sys.executable, '-m', 'pip', 'install', '-r', '/Workspace/migration-dependencies/default_requirements.txt'],
    capture_output=True, text=True, timeout=600
)
# Show just the install summary
lines = result.stdout.split('\\n')
for line in lines:
    if 'Successfully installed' in line or 'already satisfied' in line.lower() or 'ERROR' in line:
        print(line)
if result.returncode != 0:
    print('STDERR:', result.stderr[-500:])
print(f'Exit code: {result.returncode}')
""", timeout=600)

        # Step 5: Write copy_jars.sh init script
        await run_step(session, "Write copy_jars.sh", """
script = '''#!/bin/bash
DEST=/aidp/libraries/java/jars
SRC=/Workspace/migration-dependencies/jars
for jar in "$SRC"/*.jar; do
    name=$(basename "$jar")
    if [ ! -f "$DEST/$name" ]; then
        cp "$jar" "$DEST/$name"
        echo "COPIED: $name"
    fi
done
echo "JARs deployed to Spark classpath."
'''
with open('/Workspace/migration-dependencies/copy_jars.sh', 'w') as f:
    f.write(script)
import os
os.chmod('/Workspace/migration-dependencies/copy_jars.sh', 0o755)
print('copy_jars.sh written and made executable')
""")

        # Step 6: Test JAR class loading
        await run_step(session, "Test class loading (NOTE: may need cluster restart)", """
tests = [
    ('org.apache.hudi.DataSourceReadOptions', 'Hudi'),
    ('com.typesafe.scalalogging.Logger', 'scala-logging'),
    ('io.delta.tables.DeltaTable', 'Delta Lake'),
]
for class_name, label in tests:
    try:
        cls = sc._jvm.java.lang.Class.forName(class_name)
        print(f'OK: {label}')
    except:
        print(f'NOT LOADED (needs restart): {label}')
""")

        # Final summary
        await run_step(session, "Setup Summary", """
import os
print('=== Migration Cluster Setup Summary ===')
print()

# Workspace deps
ws_jars = [f for f in os.listdir('/Workspace/migration-dependencies/jars') if f.endswith('.jar')]
print(f'/Workspace/migration-dependencies/jars: {len(ws_jars)} JARs')

# Classpath JARs
cp_jars = [f for f in os.listdir('/aidp/libraries/java/jars') if f.endswith('.jar')]
print(f'/aidp/libraries/java/jars: {cp_jars} JARs')

# requirements.txt
print(f'default_requirements.txt: {os.path.exists("/Workspace/migration-dependencies/default_requirements.txt")}')
print(f'copy_jars.sh: {os.path.exists("/Workspace/migration-dependencies/copy_jars.sh")}')

print()
print('NOTE: If class loading test shows NOT LOADED, the cluster needs to be')
print('restarted for JARs in /aidp/libraries/java/jars/ to take effect.')
print('After restart, run this script again with --skip-jars --skip-pip to verify.')
""")

    finally:
        await session.close()

    print("\n" + "=" * 60)
    print("Setup complete. If JARs need a restart, restart the cluster and re-run with:")
    print(f"  python3 setup_migration_cluster.py --cluster {args.cluster} --skip-jars --skip-pip")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
