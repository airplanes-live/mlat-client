#!/bin/bash

IPATH=/usr/local/share/airplanes
VENV="$IPATH/venv"
BACKUP="$VENV-backup"

cd "$(dirname "$0")" || exit 1
mkdir -p "$IPATH" || exit 1

if [[ -e "$BACKUP" ]]; then
    rm -rf "$VENV"
    mv "$BACKUP" "$VENV" || exit 1
fi

if [[ -e "$VENV" ]]; then
    mv "$VENV" "$BACKUP" || exit 1
fi

build() {
    python3 -m venv "$VENV" || return 1
    source "$VENV/bin/activate" || return 1
    python3 -c "import setuptools" 2>/dev/null || python3 -m pip install setuptools || return 1
    python3 setup.py build || return 1
    python3 setup.py install || return 1
}

if ( build ); then
    rm -rf "$BACKUP"
    git rev-parse HEAD > "$IPATH/mlat_version" 2>/dev/null || rm -f "$IPATH/mlat_version"
else
    rm -rf "$VENV"
    if [[ -e "$BACKUP" ]]; then
        mv "$BACKUP" "$VENV"
        echo "Installing mlat-client failed, the previous version has been restored." >&2
    else
        echo "Installing mlat-client failed, there was no previous version to restore." >&2
    fi
    exit 1
fi
