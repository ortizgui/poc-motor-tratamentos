#!/usr/bin/env bash
# Cria o repo privado no GitHub e publica a main. Idempotente.
#
# Uso:
#   GITHUB_TOKEN=... scripts/publish.sh            # cria (se não existir) e publica
#   GITHUB_TOKEN=... scripts/publish.sh --check    # só valida o token, não muta nada
#
# Não imprime o token em nenhum caminho. Ao final, remove o token da URL do remote.
set -euo pipefail

OWNER="${OWNER:-ortizgui}"
REPO="${REPO:-motor-tratamentos}"
DESC="${DESC:-POC: motor de tratamentos batch+online (Docker, SQS emulado, Postgres)}"
API="https://api.github.com"
CHECK_ONLY=false
[[ "${1:-}" == "--check" ]] && CHECK_ONLY=true

: "${GITHUB_TOKEN:?defina GITHUB_TOKEN (ou leia de /opt/data/.env)}"

api() { # api METHOD PATH [DATA]
  local method="$1" path="$2" data="${3:-}"
  if [[ -n "$data" ]]; then
    curl -sS -X "$method" -H "Authorization: token $GITHUB_TOKEN" \
      -H "Accept: application/vnd.github+json" -H "X-GitHub-Api-Version: 2022-11-28" \
      -d "$data" "$API$path"
  else
    curl -sS -X "$method" -H "Authorization: token $GITHUB_TOKEN" \
      -H "Accept: application/vnd.github+json" -H "X-GitHub-Api-Version: 2022-11-28" \
      "$API$path"
  fi
}

echo "== 1/4 validando token"
me="$(api GET /user)"
login="$(printf '%s' "$me" | python3 -c 'import sys,json;print(json.load(sys.stdin).get("login",""))')"
if [[ -z "$login" ]]; then
  printf '%s' "$me" | python3 -c 'import sys,json;d=json.load(sys.stdin);print("FALHOU:",d.get("message"))'
  echo "token inválido ou revogado — gere um novo (escopo repo) e atualize no shipctl"
  exit 1
fi
echo "   autenticado como $login"

if $CHECK_ONLY; then echo "check ok"; exit 0; fi

echo "== 2/4 criando $OWNER/$REPO (privado)"
body=$(python3 - <<PY
import json
print(json.dumps({"name":"$REPO","private":True,"has_issues":True,"has_wiki":False,"description":"""$DESC""","auto_init":False}))
PY
)
out="$(api POST /user/repos "$body")"
state="$(printf '%s' "$out" | python3 -c 'import sys,json;d=json.load(sys.stdin);print("created" if d.get("full_name") else d.get("message","erro"))')"
if [[ "$state" == "created" ]]; then
  echo "   criado: $(printf '%s' "$out" | python3 -c 'import sys,json;print(json.load(sys.stdin)["full_name"])')"
elif printf '%s' "$out" | grep -qi "already exists"; then
  echo "   já existe, seguindo"
else
  echo "   falhou: $state"; exit 1
fi

echo "== 3/4 push da main"
git remote remove origin 2>/dev/null || true
git remote add origin "https://x-access-token:${GITHUB_TOKEN}@github.com/$OWNER/$REPO.git"
git push -u origin main
git remote set-url origin "https://github.com/$OWNER/$REPO.git"
if grep -q "x-access-token" .git/config; then echo "ERRO: token ainda na URL do remote"; exit 1; fi
echo "   push ok; remote limpo"

echo "== 4/4 verificando no remoto"
api GET "/repos/$OWNER/$REPO" > /tmp/repo_check.json
python3 - <<'PY'
import json
d = json.load(open("/tmp/repo_check.json"))
print("   private=%s default=%s url=%s" % (d.get("private"), d.get("default_branch"), d.get("html_url")))
PY

local_count=$(git ls-files | wc -l | tr -d ' ')
api GET "/repos/$OWNER/$REPO/git/trees/main?recursive=1" > /tmp/tree_check.json
remote_count=$(python3 - <<'PY'
import json
t = json.load(open("/tmp/tree_check.json"))
print(len([x for x in t.get("tree", []) if x["type"] == "blob"]))
PY
)
echo "   arquivos local=$local_count remoto=$remote_count"
[[ "$local_count" == "$remote_count" ]] || { echo "divergencia de contagem"; exit 1; }
echo "OK"
