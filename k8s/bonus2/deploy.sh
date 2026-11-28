#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/../lib.sh"
cd "$ROOT"

BONUS_DIR=k8s/bonus2
OBJECTSTORES_FILE="$BONUS_DIR/objectstores.yaml"
BACKUPS_FILE="$BONUS_DIR/scheduled-backups.yaml"

patch_database() {
    local database=$1
    shift

    bank patch cluster "$database" --type=json \
        --patch-file "$BONUS_DIR/patches/$database-backup.yaml" "$@"
}

require_commands kubectl
check_bonus_context

[[ -r $OBJECTSTORES_FILE && -r $BACKUPS_FILE ]] ||
    fail 'Missing or unreadable backup configuration files.'

if grep -q REPLACE_WITH_BACKUP_BUCKET "$OBJECTSTORES_FILE"; then
    fail 'Configure external ObjectStore first.'
fi

k get crd objectstores.barmancloud.cnpg.io >/dev/null ||
    fail 'Install a compatible Barman Cloud Plugin first.'
bank get secret backup-s3-credentials >/dev/null ||
    fail 'Create the backup-s3-credentials Secret first.'

scheduled_backups=$(bank get scheduledbackups -o name)
[[ -z $scheduled_backups ]] || fail 'ScheduledBackup resources already exist.'

# Validate the existing cluster and all changes before applying them.
bash k8s/bonus1/demo.sh check
bank apply --dry-run=server -f "$OBJECTSTORES_FILE" -f "$BACKUPS_FILE" >/dev/null

for database in "${DATABASES[@]}"; do
    plugins=$(bank get cluster "$database" -o jsonpath='{.spec.plugins}')
    [[ -z $plugins || $plugins == '[]' ]] ||
        fail "$database already has plugins; review before changing."

    patch_database "$database" --dry-run=server >/dev/null
done

confirm 'Enable continuous WAL archiving and daily physical backups?'

bank apply -f "$OBJECTSTORES_FILE"
for database in "${DATABASES[@]}"; do
    patch_database "$database"
done

wait_banking
bash k8s/bonus1/demo.sh check

bank apply -f "$BACKUPS_FILE"
bank get objectstores,scheduledbackups

echo 'WAL archiving and daily backups configured. Run physical-checkpoint to verify recovery.'
