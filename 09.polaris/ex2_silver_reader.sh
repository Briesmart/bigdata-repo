#!/usr/bin/env bash
set -euo pipefail
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
POLARIS_URI="${POLARIS_URI:-http://polaris:8181}"
CATALOG="${POLARIS_CATALOG:-$LAB_BUCKET_NAME}"
API="$POLARIS_URI/api/management/v1"

TOKEN=$(curl -fsS "$POLARIS_URI/api/catalog/v1/oauth/tokens" \
  -d grant_type=client_credentials -d client_id=root -d client_secret=s3cr3t \
  -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)
AUTH=(-H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json")

status() { curl -s -o /dev/null -w '%{http_code}' "${AUTH[@]}" "$1"; }

if [ "$(status "$API/catalogs/$CATALOG/catalog-roles/silver_reader")" = 404 ]; then
  curl -fsS -X POST "${AUTH[@]}" "$API/catalogs/$CATALOG/catalog-roles" \
    -d '{"catalogRole":{"name":"silver_reader","properties":{}}}' >/dev/null
fi

for privilege in NAMESPACE_READ_PROPERTIES TABLE_LIST TABLE_READ_PROPERTIES TABLE_READ_DATA; do
  curl -fsS -X PUT "${AUTH[@]}" "$API/catalogs/$CATALOG/catalog-roles/silver_reader/grants" \
    -d "{\"grant\":{\"type\":\"namespace\",\"namespace\":[\"silver\"],\"privilege\":\"$privilege\"}}" >/dev/null
  echo "granted $privilege on namespace silver"
done
curl -fsS -X PUT "${AUTH[@]}" "$API/catalogs/$CATALOG/catalog-roles/silver_reader/grants" \
  -d '{"grant":{"type":"catalog","privilege":"CATALOG_READ_PROPERTIES"}}' >/dev/null

if [ "$(status "$API/principal-roles/silver_data_analyst")" = 404 ]; then
  curl -fsS -X POST "${AUTH[@]}" "$API/principal-roles" \
    -d '{"principalRole":{"name":"silver_data_analyst","properties":{}}}' >/dev/null
fi
curl -fsS -X PUT "${AUTH[@]}" "$API/principal-roles/silver_data_analyst/catalog-roles/$CATALOG" \
  -d '{"catalogRole":{"name":"silver_reader"}}' >/dev/null

if [ "$(status "$API/principals/silver_analyst")" = 404 ]; then
  RESP=$(curl -fsS -X POST "${AUTH[@]}" "$API/principals" \
    -d '{"principal":{"name":"silver_analyst","properties":{}},"credentialRotationRequired":false}')
else
  RESP=$(curl -fsS -X POST "${AUTH[@]}" "$API/principals/silver_analyst/reset")
fi
curl -fsS -X PUT "${AUTH[@]}" "$API/principals/silver_analyst/principal-roles" \
  -d '{"principalRole":{"name":"silver_data_analyst"}}' >/dev/null

echo "$RESP" | jq -r '"POLARIS_SILVER_READER_CREDENTIAL=\"\(.credentials.clientId):\(.credentials.clientSecret)\""' \
  >> /home/onyxia/work/.polaris-credentials.env
echo "Credential ajouté à /home/onyxia/work/.polaris-credentials.env (POLARIS_SILVER_READER_CREDENTIAL)"

curl -fsS "${AUTH[@]}" "$API/catalogs/$CATALOG/catalog-roles/silver_reader/grants" | jq .
