#!/usr/bin/env bash

today=$(date "+%F")
dir=$(dirname "$0")
current_year=$(date "+%Y")

racket -y ${dir}/earnings-calendar-extract.rkt -a "$2" -c "$3" -r "$4"
racket -y ${dir}/earnings-calendar-transform-load.2026-12-06.rkt -p "$1"

7zr a /var/local/zacks/earnings-calendar/${current_year}.7z /var/local/zacks/earnings-calendar/${today}

racket -y ${dir}/dump-dolt-earnings-calendar.rkt -p "$1"
