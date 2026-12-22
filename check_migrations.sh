#!/bin/sh
DIR="${1:-migrations}"

if [ ! -d "$DIR" ]; then
  printf '%s\n' "Directory '$DIR' not found."
  exit 2
fi

# Collect pairs "prefix type" and get into awk to check
for f in "$DIR"/*.up.sql "$DIR"/*.down.sql; do
  [ -e "$f" ] || continue
  fname=${f##*/}
  prefix=${fname%%_*}

  # Prefix must consists only from digits
  case "$prefix" in
    (*[!0-9]*|"") continue ;;
  esac

  case "$fname" in
    *.up.sql) type=up ;;
    *.down.sql) type=down ;;
    *) continue ;;
  esac

  printf '%s %s\n' "$prefix" "$type"
done | awk '
{
  p=$1; t=$2
  if (t=="up") up[p]++
  else if (t=="down") down[p]++
  seen[p]=1
}
END {
  if (length(seen)==0) {
    print "No migration SQL files found."
    exit 0
  }
  bad=0
  for (p in seen) {
    u=(p in up?up[p]:0)
    d=(p in down?down[p]:0)
    if (u!=1 || d!=1) {
      printf("Prefix %s: up=%d, down=%d (expected 1 and 1)\n", p, u, d)
      bad=1
    }
  }
  if (bad) {
    print "ERROR: Some prefixes dont have exactly one .up.sql and one .down.sql."
    exit 1
  } else {
    print "OK: all prefixes have exactly one .up.sql and one .down.sql."
    exit 0
  }
}'
