#!/usr/bin/env python3
"""
Build script for NMEA Network Terminal
Creates a single-file executable using PyInstaller
"""

import os
import sys
import subprocess
import shutil
from pathlib import Path

def clean_build():
    """Clean previous build artifacts"""
    print("Cleaning previous build artifacts...")
    dirs_to_clean = ['build', 'dist', '__pycache__']
    for dir_name in dirs_to_clean:
        if os.path.exists(dir_name):
            shutil.rmtree(dir_name)
            print(f"  Removed {dir_name}/")

    # Remove spec file if exists
    spec_file = 'main.spec'
    if os.path.exists(spec_file):
        os.remove(spec_file)
        print(f"  Removed {spec_file}")

def check_pyinstaller():
    """Check if PyInstaller is installed"""
    try:
        subprocess.run(['pyinstaller', '--version'],
                      capture_output=True,
                      check=True)
        return True
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False

def install_pyinstaller():
    """Install PyInstaller"""
    print("Installing PyInstaller...")
    subprocess.run([sys.executable, '-m', 'pip', 'install', 'pyinstaller'],
                  check=True)

def build_executable():
    """Build the executable using PyInstaller"""
    print("\nBuilding executable...")

    # PyInstaller command with optimal settings for performance
    cmd = [
        'pyinstaller',
        '--onefile',                    # Single executable file
        '--windowed',                   # No console window (GUI mode)
        '--name', 'NMEANetworkTerminal', # Executable name
        '--add-data', 'index.html;.',   # Include HTML file
        '--icon', 'assets/app.ico',     # Application icon (if exists)
        '--clean',                      # Clean cache before building
        '--optimize', '2',              # Maximum optimization
        '--strip',                      # Strip debug symbols (reduces size)
        '--noupx',                      # Don't use UPX (better compatibility)
        'main.py'
    ]

    # Check if icon exists, if not, build without it
    if not os.path.exists('assets/app.ico'):
        print("Warning: assets/app.ico not found, building without icon")
        cmd.remove('--icon')
        cmd.remove('assets/app.ico')

    try:
        subprocess.run(cmd, check=True)
        print("\n✓ Build successful!")
        print(f"  Executable location: dist/NMEANetworkTerminal.exe")

        # Get file size
        exe_path = Path('dist/NMEANetworkTerminal.exe')
        if exe_path.exists():
            size_mb = exe_path.stat().st_size / (1024 * 1024)
            print(f"  File size: {size_mb:.2f} MB")

        return True
    except subprocess.CalledProcessError as e:
        print(f"\n✗ Build failed with error: {e}")
        return False

def main():
    """Main build process"""
    print("=" * 60)
    print("NMEA Network Terminal - Build Script")
    print("=" * 60)
    print()

    # Check for PyInstaller
    if not check_pyinstaller():
        print("PyInstaller not found.")
        response = input("Install PyInstaller? (y/n): ")
        if response.lower() == 'y':
            install_pyinstaller()
        else:
            print("Cannot build without PyInstaller. Exiting.")
            return 1

    # Clean previous builds
    clean_build()

    # Build executable
    if build_executable():
        print("\nBuild complete! You can find the executable in the dist/ folder.")
        print("\nTo run the application:")
        print("  1. Double-click dist/NMEANetworkTerminal.exe")
        print("  2. Open browser to http://localhost:8000")
        return 0
    else:
        return 1

if __name__ == '__main__':
    sys.exit(main())
