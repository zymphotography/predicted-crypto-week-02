#!/usr/bin/env python3
"""Sandbox entrypoint: copy PREDICTED.json to /output (mode 0644)."""
import os, shutil, stat

def main():
    src = "/bot/PREDICTED.json" if os.path.exists("/bot/PREDICTED.json") else "PREDICTED.json"
    os.makedirs("/output", exist_ok=True)
    dst = "/output/PREDICTED.json"
    shutil.copyfile(src, dst)
    os.chmod(dst, stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)

if __name__ == "__main__":
    main()
