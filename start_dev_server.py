#!/usr/bin/env python3
"""
Start the bike network traffic visualization server and open the demo.

Usage:
    python start_dev_server.py

This will:
1. Start an HTTP server on port 8765 serving the repository root
2. Print the URL to view the Boston demo widget
3. Keep running until you press Ctrl+C
"""
import http.server
import socketserver
import webbrowser
import sys
import os
from pathlib import Path

PORT = 8765
os.chdir(Path(__file__).parent)

# Check if sidecar data exists
demo_path = Path("data/boston/2026-03/demo_widget.html")
if not demo_path.exists():
    print("⚠️  Warning: Boston demo not found. Run the export script first:")
    print("   .venv/bin/python scripts/export_month_parquet.py boston 2026 3 \\")
    print("       --out data/boston/2026-03 --parquet-url http://localhost:8765/data/boston/2026-03")
    print()

print(f"🚀 Starting HTTP server on port {PORT}...")
print(f"📍 Repository root: {os.getcwd()}")
print()
print("📱 Available demos:")
if demo_path.exists():
    print(f"   • Boston: http://localhost:{PORT}/data/boston/2026-03/demo_widget.html")
print()
print("💡 Tips:")
print("   • The rides animate automatically when the widget loads")
print("   • Click on stations or clustergram cells to filter rides")
print("   • Use the 'Rides' slider to control the number of animated rides")
print("   • Toggle 'Show routes' to see street-level paths")
print()
print("Press Ctrl+C to stop the server")
print()

# Try to open the demo in the default browser
demo_url = f"http://localhost:{PORT}/data/boston/2026-03/demo_widget.html"
if demo_path.exists():
    try:
        webbrowser.open(demo_url)
        print(f"🌐 Opening {demo_url} in your default browser...")
    except Exception as e:
        print(f"⚠️  Could not open browser automatically: {e}")

print()

# Start the server
Handler = http.server.SimpleHTTPRequestHandler
with socketserver.TCPServer(("", PORT), Handler) as httpd:
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n\n👋 Server stopped.")
        sys.exit(0)