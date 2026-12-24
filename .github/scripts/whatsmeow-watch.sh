#!/usr/bin/env bash
# Opens (or updates) the issue "o whatsmeow andou" when the whatsmeow pin of main, or of
# the latest published release, is LIMIT_DAYS or more behind tulir/whatsmeow main.
#
# Dependabot never proposes this bump: whatsmeow has no tags, so go.mod carries a
# pseudo-version, and Dependabot does not move one pseudo-version to a newer one. From
# 2026-08-21 to 2026-12-06 not one of its weekly pull requests touched whatsmeow, and on
# 2026-12-07 WhatsApp refused the version compiled into that pin (405) on every native
# session at once. The connector now fetches the version at runtime, which covers the
# version number; what it cannot cover is protocol that changed with it, and that only
# arrives with a bump and a release. The latest release is watched as well as main
# because on that day main had the new pin and no release carried it.
#
# The body has no clock in it: it only changes when upstream, a pin or a published
# image does, which is what lets a run with nothing new leave the issue alone.
set -euo pipefail

upstream="tulir/whatsmeow"
title="o whatsmeow andou"
marker="<!-- whatsmeow-upstream-watch -->"
limit_days=${LIMIT_DAYS:-21}
repo=${GITHUB_REPOSITORY:-$(gh repo view --json nameWithOwner --jq .nameWithOwner)}

# pin_at prints the whatsmeow commit (12 hex) go.mod pins at a ref of this repository.
pin_at() {
	gh api "repos/$repo/contents/go.mod?ref=$1" --jq .content | base64 -d |
		awk '$1 == "go.mau.fi/whatsmeow" { print $2 }' | sed -E 's/.*-([0-9a-f]{12})$/\1/'
}

# commit_epoch and commit_day print an upstream commit's date as epoch seconds and as a day.
commit_epoch() { gh api "repos/$upstream/commits/$1" --jq '.commit.committer.date | fromdateiso8601'; }
commit_day() { gh api "repos/$upstream/commits/$1" --jq '.commit.committer.date[0:10]'; }

# wa_version prints the WhatsApp Web version compiled into whatsmeow at a commit.
wa_version() {
	gh api "repos/$upstream/contents/store/clientpayload.go?ref=$1" --jq .content | base64 -d |
		sed -nE 's/^var waVersion = WAVersionContainer\{([0-9]+), ([0-9]+), ([0-9]+)\}.*/\1.\2.\3/p'
}

main_sha=$(gh api "repos/$upstream/commits/main" --jq .sha)
main_epoch=$(commit_epoch "$main_sha")

# The newest version tag with an image, not the newest GitHub Release: publish.yml builds
# the image on the tag push, so a tag with no Release attached still ships, and a tag whose
# build failed never reached an instance. Only a 404 means there is no image. Any other
# answer ends the run before an issue is touched, because a registry that is down says
# nothing about what was published.
tags=$(gh api --paginate "repos/$repo/tags" --jq '.[].name' | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' | sort -rV)
token=$(curl -sSf --retry 3 --max-time 30 "https://ghcr.io/token?scope=repository:$repo:pull" | jq -er .token)
release=""
unpublished=""
for tag in $tags; do
	status=$(curl -sSI --retry 3 --max-time 30 -o /dev/null -w '%{http_code}' \
		-H "Authorization: Bearer $token" \
		-H "Accept: application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json" \
		"https://ghcr.io/v2/$repo/manifests/${tag#v}")
	case "$status" in
	200)
		release=$tag
		break
		;;
	404) unpublished+="${unpublished:+, }\`$tag\`" ;;
	*)
		echo "::error::ghcr.io answered $status for the image of $tag"
		exit 1
		;;
	esac
done
if [ -z "$release" ]; then
	echo "::error::no version tag of $repo has an image on ghcr.io"
	exit 1
fi
missing=""
if [ -n "$unpublished" ]; then
	echo "::warning::version tags newer than $release with no image on ghcr.io: $unpublished"
	missing="Tags mais novas que \`$release\` sem imagem publicada em \`ghcr.io/$repo\`: $unpublished. Elas não chegaram a nenhuma instância, então a comparação usa a \`$release\`."$'\n\n'
fi

stale=0
sections=""
for ref in main "$release"; do
	pin=$(pin_at "$ref")
	lag=$(((main_epoch - $(commit_epoch "$pin")) / 86400))
	if [ "$lag" -ge "$limit_days" ]; then
		stale=1
	fi
	sections+="## \`$ref\`"$'\n\n'
	sections+="Fixado em \`$pin\` de $(commit_day "$pin"), que se apresenta ao WhatsApp como \`$(wa_version "$pin")\`. $lag dias atrás do \`main\` do upstream."$'\n\n'
	# shellcheck disable=SC2016 # the backticks are markdown inside a jq string
	sections+=$(gh api "repos/$upstream/compare/$pin...$main_sha" \
		--jq '"Commits do upstream que este pin não tem: \(.ahead_by) (os últimos 15 abaixo).\n", (.commits[-15:][] | "- `\(.sha[0:10])` \(.commit.message | split("\n")[0])")')
	sections+=$'\n\n'
done

# By the marker the body opens with, so a renamed issue is still this one. The title is
# what is left when somebody rewrote the body.
existing=$(gh issue list --repo "$repo" --state open --limit 1000 --json number,title,body \
	--jq "(map(select(.body | startswith(\"$marker\"))) + map(select(.title == \"$title\")))[0].number // empty")

if [ "$stale" = 0 ]; then
	echo "whatsmeow: no pin is $limit_days days behind $upstream main ($main_sha)"
	# A warning nobody needs any more is closed here rather than left saying the opposite.
	if [ -n "$existing" ] && [ -z "${DRY_RUN:-}" ]; then
		gh issue close "$existing" --repo "$repo" \
			--comment "Os pins de \`main\` e de \`$release\` estão a menos de $limit_days dias do \`main\` do upstream (\`${main_sha:0:12}\`). Fechado pelo workflow."
	fi
	exit 0
fi

body="$marker
O pin do whatsmeow está $limit_days dias ou mais atrás do \`main\` do $upstream (\`${main_sha:0:12}\` de $(commit_day "$main_sha"), que se apresenta como \`$(wa_version "$main_sha")\`). Este aviso é aberto pelo workflow semanal \`whatsmeow-upstream\` e atualizado enquanto a diferença existir. O Dependabot não faz esse bump, porque o whatsmeow não tem tags.

$missing$sections
Para atualizar: \`go get go.mau.fi/whatsmeow@main && go mod tidy\`, rode \`make check\`, leia o que \`internal/engine/whatsmeow/upstream_test.go\` acusar e corte uma release para o pin chegar às instâncias."

if [ -n "${DRY_RUN:-}" ]; then
	printf '%s\n' "$body"
	exit 0
fi

if [ -z "$existing" ]; then
	gh issue create --repo "$repo" --title "$title" --body "$body"
	exit 0
fi
if [ "$(gh issue view "$existing" --repo "$repo" --json body --jq .body)" = "$body" ]; then
	echo "whatsmeow: issue #$existing already says this"
	exit 0
fi
gh issue edit "$existing" --repo "$repo" --body "$body"
gh issue comment "$existing" --repo "$repo" --body "O upstream, um pin ou a publicação de uma imagem mudou desde a última atualização deste aviso. \`main\` do upstream em \`${main_sha:0:12}\`."
