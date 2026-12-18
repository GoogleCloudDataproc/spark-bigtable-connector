# Copyright 2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


#!/bin/bash

# Fail on any error.
set -e

# Display commands being run.
# WARNING: please only enable 'set -x' if necessary for debugging, and be very
#  careful if you handle credentials (e.g. from Keystore) with 'set -x':
#  statements like "export VAR=$(cat /tmp/keystore/credentials)" will result in
#  the credentials being printed in build logs.
#  Additionally, recursive invocation with credentials as command-line
#  parameters, will print the full command, with credentials, in the build logs.
set -x

cd ${KOKORO_ARTIFACTS_DIR}/github/spark-bigtable-connector

GJF_JAR="${KOKORO_GFILE_DIR}/google-java-format-1.7-all-deps.jar"
if [[ ! -f "${GJF_JAR}" ]]; then
  GJF_JAR="$(mktemp -t google-java-format-1.7-all-deps.XXXXXX.jar)"
  trap 'rm -f "${GJF_JAR}"' EXIT
  curl -fsSL \
    "https://github.com/google/google-java-format/releases/download/google-java-format-1.7/google-java-format-1.7-all-deps.jar" \
    -o "${GJF_JAR}"
  echo "0894ee02019ee8b4acd6df09fb50bac472e7199e1a5f041f8da58d08730694aa  ${GJF_JAR}" | sha256sum -c -
fi

find spark-bigtable_2.12 spark-bigtable_2.13 spark-bigtable-spark4_2.13 spark-bigtable-core spark-bigtable-core-it -name "*.java" -type f -exec java -jar "${GJF_JAR}" --set-exit-if-changed -n {} +
