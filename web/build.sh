#!/bin/sh
# Netlify build: write config.js from environment variables.
set -eu
: "${VENANOW_SUPABASE_URL:?Set VENANOW_SUPABASE_URL in Netlify}"
: "${VENANOW_SUPABASE_KEY:?Set VENANOW_SUPABASE_KEY (publishable key) in Netlify}"
: "${VENANOW_API_URL:?Set VENANOW_API_URL in Netlify}"
case "$VENANOW_SUPABASE_KEY" in
  *service_role*|sb_secret_*) echo "Refusing to publish a secret key" >&2; exit 1 ;;
esac
cat > config.js <<CFG
window.VENANOW_CONFIG = {
  supabaseUrl: "$VENANOW_SUPABASE_URL",
  supabaseKey: "$VENANOW_SUPABASE_KEY",
  apiUrl: "$VENANOW_API_URL",
};
CFG
echo "config.js written"
