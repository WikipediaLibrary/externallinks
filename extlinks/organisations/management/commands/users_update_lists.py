import logging
import os
import requests

from extlinks.common.management.commands import BaseCommand
from django.db import close_old_connections, transaction

from extlinks.organisations.models import Organisation, User

logger = logging.getLogger("django")

# (connect, read) in seconds.
REQUEST_TIMEOUT = (10, 60)


class Command(BaseCommand):
    help = "Updates organisation user lists who have a user_list_url"

    def _handle(self, *args, **options):
        # TODO: Hacky way to get TWL working, needs to be flexible.
        auth_key = os.environ["TWL_API_TOKEN"]

        user_list_orgs = Organisation.objects.filter(username_list_url__isnull=False)

        # Catch per organisation so one bad response does not send the whole
        # batch back through BaseCommand's retries.
        for organisation in user_list_orgs:
            try:
                self._sync_organisation(organisation, auth_key)
            except Exception:
                logger.exception(
                    f"users_update_lists: failed to update {organisation.name}"
                )

        close_old_connections()

    def _fetch_usernames(self, organisation, auth_key):
        response = requests.get(
            organisation.username_list_url,
            headers={"Authorization": "Token {}".format(auth_key)},
            timeout=REQUEST_TIMEOUT,
        )
        response.raise_for_status()
        json_response = response.json()

        if not isinstance(json_response, list):
            raise ValueError(
                f"Expected a list, got {type(json_response).__name__}"
            )
        return {result["wp_username"] for result in json_response}

    def _sync_organisation(self, organisation, auth_key):
        incoming = self._fetch_usernames(organisation, auth_key)
        current = set(organisation.username_list.values_list("pk", flat=True))

        # An empty list is far more likely an upstream fault than every
        # user losing access, so do not wipe the list.
        if not incoming and current:
            raise ValueError(
                f"Refusing to empty a list of {len(current)} users"
            )

        with transaction.atomic():
            # Skip exact matches so the usual sync inserts nothing. What's left
            # can still hold a name the column's collation equates with a
            # stored one (case or accents), so let those conflicts go.
            existing = set(
                User.objects.filter(username__in=incoming).values_list(
                    "username", flat=True
                )
            )
            User.objects.bulk_create(
                [User(username=username) for username in incoming - existing],
                ignore_conflicts=True,
            )

            # Resolve names to users through the database, like
            # linkevents_collect does, then diff on pks rather than
            # clearing and re-adding, so a no-op sync inserts no rows into
            # the join table (T434529).
            wanted = set(
                User.objects.filter(username__in=incoming).values_list(
                    "pk", flat=True
                )
            )
            to_add = wanted - current
            to_remove = current - wanted
            if to_add:
                organisation.username_list.add(*to_add)
            if to_remove:
                organisation.username_list.remove(*to_remove)
            # Useful for health check
            organisation.save()

        logger.info(
            f"users_update_lists: {organisation.name}: "
            f"{len(to_add)} added, {len(to_remove)} removed"
        )
