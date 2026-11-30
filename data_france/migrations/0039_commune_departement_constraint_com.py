from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("data_france", "0038_senateurs"),
    ]

    operations = [
        migrations.RemoveConstraint(
            model_name="commune",
            name="commune_departement_constraint",
        ),
        migrations.AddConstraint(
            model_name="commune",
            constraint=models.CheckConstraint(
                check=models.Q(
                    models.Q(("departement_id__isnull", False), ("type", "COM")),
                    models.Q(
                        ("code__regex", "^97[578]"),
                        ("departement_id__isnull", True),
                        ("type", "COM"),
                    ),
                    models.Q(
                        ("departement__isnull", True),
                        models.Q(("type", "COM"), _negated=True),
                    ),
                    _connector="OR",
                ),
                name="commune_departement_constraint",
            ),
        ),
    ]
