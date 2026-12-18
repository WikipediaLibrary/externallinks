import datetime
import gzip
import json
import os
import re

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
from extlinks.common.helpers import batch_iterator
from extlinks.organisations.models import Collection, Organisation

CHUNK_SIZE = 10_000
MODELS = [LinkAggregate, UserAggregate, PageProjectAggregate]
TOP_TOTALS = {
    ProgramTopOrganisationsTotal: "fill_top_organisations_totals",
    ProgramTopProjectsTotal: "fill_top_projects_totals",
    ProgramTopUsersTotal: "fill_top_users_totals",
}
FIXTURE_NAME = re.compile(r"(\w+?)_(\d{8})_(\d{8})\.jsonl\.gz")
# Signed maximums, as Django creates its auto fields.
ID_MAX = {"int": 2**31 - 1, "bigint": 2**63 - 1}


def parse_date(arg):
    return datetime.datetime.strptime(arg, "%Y-%m-%d").date()


class Command(BaseCommand):
    help = (
        "export: write link, user and page/project aggregate rows in a date "
        "range to one gzipped JSONL fixture per table, primary keys nulled. "
        "load: in one transaction, replace the range in those tables with the "
        "fixtures, then clear and refill the program top totals from the "
        "range's first month. Stop the crons container before loading: the "
        "top totals fills would race the refill."
    )

    def add_arguments(self, parser):
        parser.add_argument("action", choices=["export", "load"])
        parser.add_argument(
            "filenames", nargs="*", help="load: one fixture per aggregate table."
        )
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
            "-o",
            "--output",
            default="backup",
            help="export: directory to write the fixtures to.",
        )

    def handle(self, *args, **options):
        start, end = options["from_date"], options["to_date"]
        if start > end:
            raise CommandError("--from is after --to")
        if options["action"] == "export":
            self.export(start, end, options["output"])
        else:
            self.load(start, end, options["filenames"])

    def export(self, start, end, output):
        for model in MODELS:
            path = os.path.join(
                output, f"{model._meta.db_table}_{start:%Y%m%d}_{end:%Y%m%d}.jsonl.gz"
            )
            rows = model.objects.filter(
                full_date__gte=start, full_date__lte=end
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
                        fixture.write(json.dumps(row, cls=DjangoJSONEncoder) + "\n")
                    count += len(chunk)
            self.stdout.write(f"Exported {count} rows to {path}")

    def load(self, start, end, filenames):
        fixtures = self.check_fixtures(start, end, filenames)
        for model, (_, count) in fixtures.items():
            self.check_id_headroom(model, count)

        with transaction.atomic():
            for model, (path, count) in fixtures.items():
                window = model.objects.filter(full_date__gte=start, full_date__lte=end)
                deleted, _ = window.delete()
                with gzip.open(path, "rt", encoding="utf-8") as fixture:
                    rows = (
                        d.object for d in serializers.deserialize("jsonl", fixture)
                    )
                    for batch in batch_iterator(rows, CHUNK_SIZE):
                        model.objects.bulk_create(batch)
                        # DEBUG keeps every query's SQL; these are 10k rows each.
                        reset_queries()
                loaded = window.count()
                if loaded != count:
                    raise CommandError(
                        f"{model._meta.label}: {loaded} rows in range after "
                        f"loading {count}; rolled back"
                    )
                self.stdout.write(
                    f"{model._meta.label}: replaced {deleted} rows with {loaded}"
                )

            # Top totals are keyed on each month's last day and the fills only
            # upsert, so we clear from the first month on and recompute it all.
            month = start.replace(day=1)
            for model, fill in TOP_TOTALS.items():
                deleted, _ = model.objects.filter(full_date__gte=month).delete()
                self.stdout.write(
                    f"{model._meta.label}: cleared {deleted} rows from {month}"
                )
                call_command(fill, f"--date={month:%Y-%m}")

    def check_fixtures(self, start, end, filenames):
        """
        Read every fixture once without writing, so a bad row stops the load
        before it allocates any ids. The table and range come from the export's
        filename: a fixture narrower than --from/--to would delete rows it
        can't put back.
        """
        models_by_table = {m._meta.db_table: m for m in MODELS}
        org_ids = set(Organisation.objects.values_list("pk", flat=True))
        collection_ids = set(Collection.objects.values_list("pk", flat=True))
        fixtures = {}
        for path in filenames:
            match = FIXTURE_NAME.fullmatch(os.path.basename(path))
            model = match and models_by_table.get(match[1])
            if not model:
                raise CommandError(f"{path} isn't an aggregates_window export")
            if match.groups()[1:] != (f"{start:%Y%m%d}", f"{end:%Y%m%d}"):
                raise CommandError(
                    f"{path} covers {match[2]}-{match[3]}, not --from/--to"
                )
            if model in fixtures:
                raise CommandError(f"Two fixtures for {model._meta.label}")
            count = 0
            with gzip.open(path, "rt", encoding="utf-8") as fixture:
                for d in serializers.deserialize("jsonl", fixture):
                    row = d.object
                    problem = None
                    if type(row) is not model:
                        problem = f"unexpected {row._meta.label}"
                    elif row.pk is not None:
                        problem = f"pk {row.pk} is set"
                    elif not start <= row.full_date <= end:
                        problem = f"full_date {row.full_date} outside the range"
                    elif row.organisation_id not in org_ids:
                        problem = f"no organisation {row.organisation_id}"
                    elif row.collection_id not in collection_ids:
                        problem = f"no collection {row.collection_id}"
                    if problem:
                        raise CommandError(f"{path}, row {count + 1}: {problem}")
                    count += 1
            fixtures[model] = (path, count)

        missing = [m._meta.label for m in MODELS if m not in fixtures]
        if missing:
            raise CommandError(f"No fixture for {', '.join(missing)}")
        return fixtures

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
