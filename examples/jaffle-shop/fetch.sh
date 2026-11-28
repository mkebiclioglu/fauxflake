#!/bin/sh
# Fetch jaffle-shop at the commit this example was made with, into ./jaffle-shop, and put this example's
# fauxflake.yml beside its dbt_project.yml. jaffle-shop is dbt Labs' project: it is fetched, not copied here.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
commit=5beb145b00f5465ec759cfcdd9745e858818cf95
dir="$here/jaffle-shop"
if [ ! -d "$dir/.git" ]; then
  git clone --quiet https://github.com/dbt-labs/jaffle-shop.git "$dir"
fi
git -C "$dir" checkout --quiet --detach "$commit"
rm -rf "$dir/seeds/jaffle-data"  # (the raw tables it loads as seeds are what fauxflake generates)
cp "$here/fauxflake.yml" "$dir/fauxflake.yml"
echo "jaffle-shop at ${commit%"${commit#???????}"} in $dir"
