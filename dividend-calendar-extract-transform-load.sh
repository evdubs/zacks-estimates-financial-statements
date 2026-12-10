#!/usr/bin/env bash

today=$(date "+%F")
dir=$(dirname "$0")
current_year=$(date "+%Y")

racket -y ${dir}/dividend-calendar-extract.rkt -a "$2" -c "$3" -r "$4"
racket -y ${dir}/dividend-calendar-transform-load.2026-12-06.rkt -p "$1"

7zr a /var/local/zacks/dividend-calendar/${current_year}.7z /var/local/zacks/dividend-calendar/${today}

# racket -y ${dir}/dump-dolt-dividend-calendar.rkt -p "$1"
