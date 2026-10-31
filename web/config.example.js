// Copy to config.js for local use. On Netlify, build.sh writes config.js from
// environment variables, so nothing here is committed.
// The publishable key is meant for browsers: every table is protected by row
// level security, so it can only read what the signed-in person owns.
// Never put the service key here.
window.VENANOW_CONFIG = {
  supabaseUrl: "https://your-project.supabase.co",
  supabaseKey: "sb_publishable_...",
  apiUrl: "https://venanow-api.onrender.com",
};
