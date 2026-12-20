#!/bin/bash
# Configure OnDemand for this stack and run Apache in the foreground.
set -euo pipefail

: "${OOD_PORT:?}" "${KC_PORT:?}"
REALM="${KC_REALM:-kcrealm}"
# Users' tokens carry Keycloak's public URL as issuer; the container reaches
# Keycloak by its service name for discovery and keys.
ISSUER="http://localhost:${KC_PORT}/auth/realms/${REALM}"
KC_INTERNAL="${KC_INTERNAL_URL:-http://keycloak:8080/auth}/realms/${REALM}"
AUDIENCE="${BRIDGE_AUDIENCE:-waldur-ood-bridge}"
OOD_CLIENT_ID="${OOD_CLIENT_ID:-ondemand}"

# Cluster homes (a shared filesystem with the cluster, as on a real site).
for u in alice bob mallory; do
  install -d -o "$u" -g "$u" -m 0700 "/home/$u"
done

cat > /etc/ood/config/ood_portal.yml <<YAML
servername: localhost
port: ${OOD_PORT}
listen_addr_port: ${OOD_PORT}
logroot: /var/log/httpd
oidc_uri: /oidc
oidc_provider_metadata_url: ${KC_INTERNAL}/.well-known/openid-configuration
oidc_client_id: ${OOD_CLIENT_ID}
oidc_client_secret: ${OOD_CLIENT_SECRET:-ondemand-poc-secret}
oidc_remote_user_claim: preferred_username
oidc_scope: "openid profile email"
oidc_crypto_passphrase: "${OIDC_CRYPTO_PASSPHRASE:-change-me-poc-passphrase}"
oidc_settings:
  OIDCPassIDTokenAs: serialized
  OIDCPassRefreshToken: "On"
  OIDCPassClaimsAs: environment
  OIDCStripCookies: mod_auth_openidc_session mod_auth_openidc_session_chunks mod_auth_openidc_session_0 mod_auth_openidc_session_1
  # Bearer tokens (resource-server mode), for the bridge's locations only.
  OIDCOAuthVerifyJwksUri: ${KC_INTERNAL}/protocol/openid-connect/certs
  OIDCOAuthRemoteUserClaim: preferred_username
auth:
  - "AuthType openid-connect"
  - "Require valid-user"
YAML

/opt/ood/ood-portal-generator/sbin/update_ood_portal --force >/dev/null
conf=/etc/httpd/conf.d/ood-portal.conf
block=$(sed -e "s|@ISSUER@|${ISSUER}|g" -e "s|@AUDIENCE@|${AUDIENCE}|g" \
            -e "s|@OOD_CLIENT_ID@|${OOD_CLIENT_ID}|g" /etc/ood/bridge-locations.conf)
# Before the last </VirtualHost>: after every generated location.
python3 - "$conf" "$block" <<'PY'
import sys
path, block = sys.argv[1], sys.argv[2]
text = open(path).read()
i = text.rindex("</VirtualHost>")
open(path, "w").write(text[:i] + block + "\n" + text[i:])
PY
# Plain HTTP on localhost for the PoC (mod_ssl's default site has no certificate).
rm -f /etc/httpd/conf.d/ssl.conf
grep -q "^Listen 80$" /etc/httpd/conf/httpd.conf && sed -i 's/^Listen 80$/#Listen 80/' /etc/httpd/conf/httpd.conf

httpd -t
exec httpd -DFOREGROUND
