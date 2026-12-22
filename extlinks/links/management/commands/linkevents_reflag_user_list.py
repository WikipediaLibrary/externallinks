import datetime
from collections import Counter, defaultdict

from django.contrib.contenttypes.models import ContentType
from django.core.management.base import BaseCommand

from extlinks.links.models import LinkEvent, URLPattern
from extlinks.organisations.models import Organisation

CHUNK_SIZE = 10_000


def parse_date(arg):
    return datetime.datetime.strptime(arg, "%Y-%m-%d").date()


class Command(BaseCommand):
    help = (
        "Set on_user_list for off-list LinkEvents in a date range whose user "
        "is on the organisation's current user list. Never clears the flag. "
        "Aggregates covering the range need rebuilding afterwards."
    )

    def add_arguments(self, parser):
        parser.add_argument(
            "--from",
            dest="from_date",
            required=True,
            type=parse_date,
            help="First day to re-flag, YYYY-MM-DD (UTC, inclusive).",
        )
        parser.add_argument(
            "--to",
            dest="to_date",
            required=True,
            type=parse_date,
            help="Last day to re-flag, YYYY-MM-DD (UTC, inclusive).",
        )
        parser.add_argument(
            "--dry-run",
            action="store_true",
            help="Write nothing; report flips per organisation and URL patterns "
            "whose collections disagree with their collection.",
        )

    def handle(self, *args, **options):
        dry_run = options["dry_run"]

        # We take the org from the object_id pattern's collection FK, as
        # linkevents_collect does. The aggregate fills count the event under
        # the collections M2M instead; --dry-run lists where the two disagree.
        patterns = URLPattern.objects.select_related("collection")
        if dry_run:
            patterns = patterns.prefetch_related("collections")
        org_by_pattern = {}
        for pattern in patterns:
            if pattern.collection and pattern.collection.organisation_id:
                org_by_pattern[pattern.pk] = pattern.collection.organisation_id
            if dry_run:
                self.report_pattern(pattern)

        users_by_org = defaultdict(set)
        for org_id, user_id in Organisation.username_list.through.objects.values_list(
            "organisation_id", "user_id"
        ):
            users_by_org[org_id].add(user_id)

        start = datetime.datetime.combine(
            options["from_date"], datetime.time.min, datetime.timezone.utc
        )
        end = datetime.datetime.combine(
            options["to_date"] + datetime.timedelta(days=1),
            datetime.time.min,
            datetime.timezone.utc,
        )
        events = LinkEvent.objects.filter(
            content_type=ContentType.objects.get_for_model(URLPattern),
            timestamp__gte=start,
            timestamp__lt=end,
            on_user_list=False,
        ).order_by("id")

        flips_by_org = Counter()
        no_org = 0
        last_id = 0
        while True:
            chunk = list(
                events.filter(id__gt=last_id).values_list(
                    "id", "object_id", "username_id"
                )[:CHUNK_SIZE]
            )
            if not chunk:
                break
            last_id = chunk[-1][0]

            flip_ids = []
            for event_id, pattern_id, user_id in chunk:
                org_id = org_by_pattern.get(pattern_id)
                if org_id is None:
                    no_org += 1
                elif user_id in users_by_org[org_id]:
                    flip_ids.append(event_id)
                    flips_by_org[org_id] += 1

            if flip_ids and not dry_run:
                LinkEvent.objects.filter(pk__in=flip_ids).update(on_user_list=True)

        org_names = dict(Organisation.objects.values_list("pk", "name"))
        for org_id, count in sorted(flips_by_org.items()):
            self.stdout.write(f"{org_names[org_id]} ({org_id}): {count}")
        self.stdout.write(
            f"{'Would flip' if dry_run else 'Flipped'} "
            f"{sum(flips_by_org.values())} events; skipped {no_org} whose "
            "URL pattern has no organisation"
        )

    def report_pattern(self, pattern):
        collections = list(pattern.collections.all())
        org_ids = {c.organisation_id for c in collections}
        if len(org_ids) > 1:
            self.stdout.write(
                f"Pattern {pattern.pk} ({pattern.url}): collections span "
                f"organisations {sorted(org_ids, key=str)}"
            )
        # We leave out orphan patterns; their events show up in the skipped count.
        collection_ids = sorted(c.pk for c in collections)
        if (collection_ids or pattern.collection_id) and collection_ids != [
            pattern.collection_id
        ]:
            self.stdout.write(
                f"Pattern {pattern.pk} ({pattern.url}): collections "
                f"{collection_ids} disagree with collection {pattern.collection_id}"
            )
