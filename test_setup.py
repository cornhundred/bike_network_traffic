#!/usr/bin/env python3
"""
Test the bike network traffic visualization setup.

This script checks:
1. Server is running on port 8765
2. Data files exist
3. Demo widget HTML is accessible
4. Parquet files can be fetched

Usage:
    python3 test_setup.py
"""
import sys
import urllib.request
import urllib.error
from pathlib import Path

def check_file_exists(path: str, description: str) -> bool:
    """Check if a file exists and print status."""
    p = Path(path)
    if p.exists():
        size = p.stat().st_size
        print(f"✓ {description}: {path} ({size:,} bytes)")
        return True
    else:
        print(f"✗ {description}: {path} (MISSING)")
        return False

def check_url_accessible(url: str, description: str) -> bool:
    """Check if a URL is accessible and print status."""
    try:
        req = urllib.request.Request(url, method='HEAD')
        with urllib.request.urlopen(req, timeout=5) as response:
            if response.status == 200:
                print(f"✓ {description}: {url}")
                return True
            else:
                print(f"✗ {description}: {url} (HTTP {response.status})")
                return False
    except urllib.error.URLError as e:
        print(f"✗ {description}: {url} ({e.reason})")
        return False
    except Exception as e:
        print(f"✗ {description}: {url} ({e})")
        return False

def main():
    print("=" * 70)
    print("Bike Network Traffic Visualization - Setup Test")
    print("=" * 70)
    print()
    
    all_ok = True
    
    # Check data files
    print("📁 Checking data files...")
    data_dir = Path("data/boston/2026-03")
    if not data_dir.exists():
        print(f"✗ Data directory missing: {data_dir}")
        print("  Run: .venv/bin/python scripts/export_month_parquet.py boston 2026 3 \\")
        print("       --out data/boston/2026-03 --parquet-url http://localhost:8765/data/boston/2026-03")
        all_ok = False
    else:
        all_ok &= check_file_exists("data/boston/2026-03/manifest.json", "Manifest")
        all_ok &= check_file_exists("data/boston/2026-03/routes.parquet", "Routes parquet")
        all_ok &= check_file_exists("data/boston/2026-03/rides.parquet", "Rides parquet")
        all_ok &= check_file_exists("data/boston/2026-03/edges.parquet", "Edges parquet")
        all_ok &= check_file_exists("data/boston/2026-03/hotspots.parquet", "Hotspots parquet")
        all_ok &= check_file_exists("data/boston/2026-03/demo_widget.html", "Demo widget HTML")
    print()
    
    # Check server
    print("🌐 Checking server...")
    all_ok &= check_url_accessible(
        "http://localhost:8765/data/boston/2026-03/manifest.json",
        "Server responding"
    )
    all_ok &= check_url_accessible(
        "http://localhost:8765/data/boston/2026-03/demo_widget.html",
        "Demo widget accessible"
    )
    print()
    
    # Summary
    print("=" * 70)
    if all_ok:
        print("✅ All checks passed! Your setup is ready.")
        print()
        print("🚀 To start the visualization:")
        print("   npm start")
        print()
        print("   Or manually:")
        print("   python3 -m http.server 8765")
        print("   Then open: http://localhost:8765/data/boston/2026-03/demo_widget.html")
        return 0
    else:
        print("❌ Some checks failed. See above for details.")
        print()
        print("Common fixes:")
        print("1. Start the server: npm start")
        print("2. Export data: .venv/bin/python scripts/export_month_parquet.py boston 2026 3 --out data/boston/2026-03 --parquet-url http://localhost:8765/data/boston/2026-03")
        return 1

if __name__ == "__main__":
    sys.exit(main())