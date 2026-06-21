#!/usr/bin/env bash
set -e

ZIP="transactor/datomic-pro-1.0.6711.zip"
DEST="peer/local-repo"

if [ ! -f "$ZIP" ]; then
  echo "ERROR: $ZIP not found. Download datomic-pro-1.0.6711.zip from https://my.datomic.com and place it in transactor/"
  exit 1
fi

echo "Extracting private Datomic jars from $ZIP..."
TMPDIR=$(mktemp -d)
unzip -q "$ZIP" -d "$TMPDIR"
DATOMIC="$TMPDIR/datomic-pro-1.0.6711"

install_jar() {
  local group_path=$1
  local artifact=$2
  local version=$3
  local src_dir=$4
  local dest="$DEST/$group_path/$artifact/$version"
  mkdir -p "$dest"
  cp "$src_dir/$artifact-$version.jar" "$dest/" 2>/dev/null || true
  # Generate minimal POM if not present
  if [ ! -f "$dest/$artifact-$version.pom" ]; then
    cat > "$dest/$artifact-$version.pom" <<EOF
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>${group_path//\//.}</groupId>
  <artifactId>$artifact</artifactId>
  <version>$version</version>
</project>
EOF
  fi
}

# Main datomic-pro jar
mkdir -p "$DEST/com/datomic/datomic-pro/1.0.6711"
cp "$DATOMIC/datomic-pro-1.0.6711.jar" "$DEST/com/datomic/datomic-pro/1.0.6711/"
cp "$DATOMIC/pom.xml" "$DEST/com/datomic/datomic-pro/1.0.6711/datomic-pro-1.0.6711.pom" 2>/dev/null || \
  cat > "$DEST/com/datomic/datomic-pro/1.0.6711/datomic-pro-1.0.6711.pom" <<EOF
<project><modelVersion>4.0.0</modelVersion><groupId>com.datomic</groupId><artifactId>datomic-pro</artifactId><version>1.0.6711</version></project>
EOF

# Private transitive deps from lib/
for jar_path in "$DATOMIC"/lib/datomic-lucene-core-*.jar \
                "$DATOMIC"/lib/memcache-asg-java-client-*.jar \
                "$DATOMIC"/lib/query-stats-*.jar \
                "$DATOMIC"/lib/query-support-*.jar; do
  [ -f "$jar_path" ] || continue
  filename=$(basename "$jar_path")
  artifact="${filename%-*}"
  version="${filename#${artifact}-}"
  version="${version%.jar}"
  dest_dir="$DEST/com/datomic/$artifact/$version"
  mkdir -p "$dest_dir"
  cp "$jar_path" "$dest_dir/"
  cat > "$dest_dir/$artifact-$version.pom" <<EOF
<project><modelVersion>4.0.0</modelVersion><groupId>com.datomic</groupId><artifactId>$artifact</artifactId><version>$version</version></project>
EOF
done

rm -rf "$TMPDIR"
echo "Done. Private jars installed to $DEST/"
