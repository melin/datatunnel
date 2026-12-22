#!/usr/bin/env bash
# Prepare an immutable input per line. The PR path consumes the standard job's archive.
set -euo pipefail
line=$1
if [[ "$BATCH" != pr ]]; then
  ./mvnw -B -ntp -Dkotlin.compiler.daemon=false clean package "-Pspark-$line" -pl assembly -am -s dev/spark/ci-settings.xml
  mkdir input
  cp -R assembly/target/runtime assembly/target/datatunnel-*.tar.gz{,.sha256} input/
  if [[ "$line" == 4.1 ]]; then
    mkdir input/extra
    while read -r sha jar; do
      dest="input/extra/${jar##*/}"
      if [[ -f "$HOME/.m2/repository/$jar" ]]; then
        cp "$HOME/.m2/repository/$jar" "$dest"
      else
        curl -fsSL --retry 4 --max-time 90 "https://repo.maven.apache.org/maven2/$jar" -o "$dest"
      fi
      echo "$sha  $dest" | sha256sum -c -
    done <dev/risks/s3a.sha256
  fi
fi
bash dev/distribution/runtime.sh "$line" input/spark input
python -B dev/risks/batch.py build "$line" input
# Keep executable bits on spark-submit across artifact transport.
tar -cf input.tar -C input .
