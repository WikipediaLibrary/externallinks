import datetime
import gzip
import json
import os
import re
import time

from django.core import serializers
from django.core.management import call_command
from django.core.management.base import BaseCommand, CommandError
from django.core.serializers.json import DjangoJSONEncoder
from django.db import connection, reset_queries, transaction

from extlinks.aggregates.models import (
    LinkAggregate,
    PageProjectAggregate,
    ProgramTopOrganisationsTotal,
    ProgramTopProjectsTotal,
    ProgramTopUsersTotal,
    UserAggregate,
)
from extlinks.common.helpers import batch_iterator, last_day
from extlinks.organisations.models import Collection, Organisation

CHUNK_SIZE = 10_000
MODELS = [LinkAggregate, UserAggregate, PageProjectAggregate]
TOP_TOTALS = {
    ProgramTopOrganisationsTotal: "fill_top_organisations_totals",
    ProgramTopProjectsTotal: "fill_top_projects_totals",
    ProgramTopUsersTotal: "fill_top_users_totals",
}
FIXTURE_NAME = re.compile(r"(\w+?)_(\d{8})_(\d{8})\.jsonl\.gz")
PURGE_DONE = re.compile(r"Purge done for trx's n:o < (\d+)")
TRX_COUNTER = re.compile(r"Trx id counter (\d+)")
PURGE_POLL_SECONDS = 60
# Signed maximums, as Django creates its auto fields.
ID_MAX = {"int": 2**31 - 1, "bigint": 2**63 - 1}


def parse_date(arg):
    return datetime.datetime.strptime(arg, "%Y-%m-%d").date()


def months(start, end):
    """
    Split start..end into (first, last) day pairs, one per calendar month,
    clipped to the range.
    """
    first = start
    while first <= end:
        last = min(end, first.replace(day=last_day(first)))
        yield first, last
        first = last + datetime.timedelta(days=1)


class Command(BaseCommand):
    help = (
        "export: write link, user and page/project aggregate rows in a date "
        "range to gzipped JSONL fixtures, one per table per month, primary "
        "keys nulled. load: replace the range in those tables with the "
        "fixtures, one transaction per month, then clear and refill the "
        "program top totals from the range's first month. A failure leaves "
        "earlier months swapped, and re-running the load is safe. Stop the "
        "crons container before loading: the top totals fills would race the "
        "refill."
    )

    def add_arguments(self, parser):
        parser.add_argument("action", choices=["export", "load"])
        parser.add_argument(
            "--from",
            dest="from_date",
            required=True,
            type=parse_date,
            help="First day of the range, YYYY-MM-DD (inclusive).",
        )
        parser.add_argument(
            "--to",
            dest="to_date",
            required=True,
            type=parse_date,
            help="Last day of the range, YYYY-MM-DD (inclusive).",
        )
        parser.add_argument(
            "-d",
            "--dir",
            default="backup",
            help="Directory export writes the fixtures to and load reads "
            "them from. load skips other files, but refuses fixtures for "
            "months outside --from/--to, so keep one export per directory.",
        )

    def handle(self, *args, **options):
        start, end = options["from_date"], options["to_date"]
        directory = options["dir"]
        if start > end:
            raise CommandError("--from is after --to")
        if not os.path.isdir(directory):
            raise CommandError(f"{directory} isn't a directory")
        if options["action"] == "export":
            self.export(start, end, directory)
        else:
            self.load(start, end, directory)

    def export(self, start, end, directory):
        for first, last in months(start, end):
            for model in MODELS:
                path = os.path.join(
                    directory,
                    f"{model._meta.db_table}_{first:%Y%m%d}_{last:%Y%m%d}.jsonl.gz",
                )
                rows = model.objects.filter(
                    full_date__gte=first, full_date__lte=last
                ).order_by("pk")
                count = 0
                last_pk = 0
                # mysqlclient buffers a whole result set, so .iterator() won't
                # save memory here; we walk the table in pk chunks instead.
                with gzip.open(path, "wt", encoding="utf-8") as fixture:
                    while chunk := list(rows.filter(pk__gt=last_pk)[:CHUNK_SIZE]):
                        last_pk = chunk[-1].pk
                        for row in serializers.serialize("python", chunk):
                            row["pk"] = None
                            fixture.write(
                                json.dumps(row, cls=DjangoJSONEncoder) + "\n"
                            )
                        count += len(chunk)
                self.stdout.write(f"Exported {count} rows to {path}")

    def load(self, start, end, directory):
        fixtures = self.check_fixtures(start, end, directory)
        for model in MODELS:
            count = sum(tables[model][1] for tables in fixtures.values())
            self.check_id_headroom(model, count)
        # Fail on an unreadable status now, before any month is swapped.
        self.purge_position()

        # A month per transaction: InnoDB keeps the file space of the rows we
        # delete, so purging each month before the next lets its inserts reuse
        # those pages instead of growing the table by the whole range.
        for (first, last), tables in fixtures.items():
            with transaction.atomic():
                for model, (path, count) in tables.items():
                    self.swap(model, first, last, path, count)
            self.wait_for_purge()

        with transaction.atomic():
            # Top totals are keyed on each month's last day and the fills only
            # upsert, so we clear from the first month on and recompute it all.
            month = start.replace(day=1)
            for model, fill in TOP_TOTALS.items():
                deleted, _ = model.objects.filter(full_date__gte=month).delete()
                self.stdout.write(
                    f"{model._meta.label}: cleared {deleted} rows from {month}"
                )
                call_command(fill, f"--date={month:%Y-%m}")

    def swap(self, model, first, last, path, count):
        window = model.objects.filter(full_date__gte=first, full_date__lte=last)
        deleted, _ = window.delete()
        with gzip.open(path, "rt", encoding="utf-8") as fixture:
            rows = (d.object for d in serializers.deserialize("jsonl", fixture))
            for batch in batch_iterator(rows, CHUNK_SIZE):
                model.objects.bulk_create(batch)
                # DEBUG keeps every query's SQL; these are 10k rows each.
                reset_queries()
        loaded = window.count()
        if loaded != count:
            raise CommandError(
                f"{model._meta.label} {first}..{last}: {loaded} rows after "
                f"loading {count}; this month rolled back"
            )
        self.stdout.write(
            f"{model._meta.label} {first}..{last}: replaced {deleted} rows "
            f"with {loaded}"
        )

    def check_fixtures(self, start, end, directory):
        """
        Read every fixture once without writing, so a bad row stops the load
        before it allocates any ids. The table and month come from the
        export's filename, and every month of --from/--to needs all three
        tables: a missing fixture would delete rows it can't put back.
        """
        models_by_table = {m._meta.db_table: m for m in MODELS}
        ranges = {f"{a:%Y%m%d}_{b:%Y%m%d}": (a, b) for a, b in months(start, end)}
        org_ids = set(Organisation.objects.values_list("pk", flat=True))
        collection_ids = set(Collection.objects.values_list("pk", flat=True))
        fixtures = {month: {} for month in ranges.values()}
        for name in sorted(os.listdir(directory)):
            match = FIXTURE_NAME.fullmatch(name)
            if not match:
                continue
            path = os.path.join(directory, name)
            model = models_by_table.get(match[1])
            if not model:
                raise CommandError(f"{path} isn't an aggregates_window export")
            month = ranges.get(f"{match[2]}_{match[3]}")
            if not month:
                raise CommandError(
                    f"{path} covers {match[2]}-{match[3]}, not a month of "
                    "--from/--to"
                )
            first, last = month
            if model in fixtures[month]:
                raise CommandError(
                    f"Two fixtures for {model._meta.label} {first}..{last}"
                )
            count = 0
            with gzip.open(path, "rt", encoding="utf-8") as fixture:
                for d in serializers.deserialize("jsonl", fixture):
                    row = d.object
                    problem = None
                    if type(row) is not model:
                        problem = f"unexpected {row._meta.label}"
                    elif row.pk is not None:
                        problem = f"pk {row.pk} is set"
                    elif not first <= row.full_date <= last:
                        problem = f"full_date {row.full_date} outside the range"
                    elif row.organisation_id not in org_ids:
                        problem = f"no organisation {row.organisation_id}"
                    elif row.collection_id not in collection_ids:
                        problem = f"no collection {row.collection_id}"
                    if problem:
                        raise CommandError(f"{path}, row {count + 1}: {problem}")
                    count += 1
            fixtures[month][model] = (path, count)

        missing = [
            f"{model._meta.label} {first}..{last}"
            for (first, last), tables in fixtures.items()
            for model in MODELS
            if model not in tables
        ]
        if missing:
            raise CommandError(f"No fixture for {', '.join(missing)}")
        return fixtures

    def purge_position(self):
        """
        Return how far purge has got and the next transaction number, from
        InnoDB's status.
        """
        if connection.vendor != "mysql":
            return None
        with connection.cursor() as cursor:
            cursor.execute("SHOW ENGINE INNODB STATUS")
            status = cursor.fetchone()[2]
        purged, counter = PURGE_DONE.search(status), TRX_COUNTER.search(status)
        if not (purged and counter):
            raise CommandError("Can't read purge progress from InnoDB's status")
        return int(purged[1]), int(counter[1])

    def wait_for_purge(self):
        """
        Every transaction committed so far is numbered below the counter, so
        once purge is past it, the month's deleted rows are gone. Interrupting
        here is safe: no transaction is open.
        """
        position = self.purge_position()
        if position is None:
            return
        _, target = position
        while (purged := self.purge_position()[0]) < target:
            self.stdout.write(f"Waiting for purge: at {purged}, need {target}")
            time.sleep(PURGE_POLL_SECONDS)

    def check_id_headroom(self, model, count):
        """
        Check against the live column, not the model: T434707 was a table
        Django thought was bigint that production still had as int.
        """
        if connection.vendor != "mysql":
            return
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT c.DATA_TYPE, t.AUTO_INCREMENT "
                "FROM information_schema.COLUMNS c "
                "JOIN information_schema.TABLES t USING (TABLE_SCHEMA, TABLE_NAME) "
                "WHERE c.TABLE_SCHEMA = DATABASE() AND c.TABLE_NAME = %s "
                "AND c.COLUMN_NAME = 'id'",
                [model._meta.db_table],
            )
            data_type, next_id = cursor.fetchone()
        if data_type not in ID_MAX or next_id + count > ID_MAX[data_type]:
            raise CommandError(
                f"{model._meta.db_table}.id is {data_type} at {next_id}; "
                f"no room for {count} rows"
            )
        self.stdout.write(
            f"{model._meta.db_table}.id: {data_type}, next {next_id}, "
            f"loading {count}"
        )
