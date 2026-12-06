export OKTA_CLIENT_SECRET="xDW8QMd8bV4yss1b_NOAs8PXEuJvZN38yigUlPwqiWXFzjrZhd_fJG-GlOBcjkNi"

CLIENT_ID='QwcTbS7a6Tn70WZo58UIl57mDxaJZp0V'

export OKTA_ACCESS_TOKEN="$(
  curl --silent --request POST \
    --url 'https://chronoracer.eu.auth0.com/oauth/token' \
    --header 'content-type: application/json' \
    --data "{
      \"client_id\":\"${CLIENT_ID}\",
      \"client_secret\":\"${OKTA_CLIENT_SECRET}\",
      \"audience\":\"https://api.chronoracer.com\",
      \"grant_type\":\"client_credentials\"
    }" |
  jq -r '.access_token // empty'
)"

test -n "$OKTA_ACCESS_TOKEN" && echo "Token obtained" || echo "No token — check client secret"
python3 curls/relay/cli.py
