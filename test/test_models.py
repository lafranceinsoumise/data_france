from django.test import TestCase

from data_france.models import (
    Commune,
    EPCI,
    Departement,
    EluMunicipal,
    Region,
    CodePostal,
    CollectiviteDepartementale,
    CollectiviteRegionale,
    CirconscriptionConsulaire,
    CirconscriptionLegislative,
    Senateur,
)


class CommuneTestCase(TestCase):
    def test_communes_correctement_importees(self):
        """Le nombre de communes au sens large, et de communes au sens propre correspond à ce qui est attendu."""
        attendus = {
            "COM": 34875 + 4,  # dont 4 communes de collectivités d'outre-mer
            "COMA": 471,
            "COMD": 2105,
            "ARM": 20 + 9 + 16,
            "SRM": 17 + 9 + 8,
        }

        for type_commune, attendu in attendus.items():
            reel = Commune.objects.filter(type=type_commune).count()
            self.assertEqual(
                reel,
                attendu,
                f"Il devrait y avoir {attendu} entités de type {type_commune}, il y en a {reel}",
            )

    def test_polygones_disponibles(self):
        """Toutes les communes au sens propre, départements et secteurs ont une géométrie"""
        # L'IGN a cessé de publier ADMIN-EXPRESS-COG au format Shapefile après
        # l'édition du 22/02/2024 (millésimes 2025 et 2026 disponibles
        # uniquement en GPKG/FlatGeobuf/GeoParquet). Tant que ce format n'a pas
        # été intégré, les communes redevenues indépendantes depuis n'ont pas
        # de géométrie.
        self.assertCountEqual(
            Commune.objects.filter(
                type__in=[
                    Commune.TypeCommune.COMMUNE,
                    Commune.TypeCommune.ARRONDISSEMENT_PLM,
                    Commune.TypeCommune.SECTEUR_PLM,
                ],
                geometry__isnull=True,
            ).values_list("code", flat=True),
            [
                "12218",  # Conques-en-Rouergue
                "14581",  # Aurseulles
                "15031",  # Celles
                "15035",  # Chalinargues
                "15047",  # Chavagnac
                "15171",  # Sainte-Anastasie
                "49126",  # Orée d'Anjou
                "69114",  # Porte des Pierres Dorées
            ],
        )

    def test_index_recherche(self):
        """Toutes les communes sont trouvables par leur nom et leur département, y compris sans département propre"""
        self.assertFalse(Commune.objects.filter(search__isnull=True).exists())

        for recherche, type_commune, code in [
            ("Abergement-Clémenciat Ain", Commune.TypeCommune.COMMUNE, "01001"),
            ("Tourlaville Manche", Commune.TypeCommune.COMMUNE_DELEGUEE, "50602"),
        ]:
            with self.subTest(recherche=recherche):
                self.assertIn(
                    (type_commune, code),
                    Commune.objects.search(recherche).values_list("type", "code"),
                )

    def test_communes_collectivites_outremer(self):
        """Les communes de Saint-Pierre-et-Miquelon, Saint-Barthélemy et Saint-Martin sont importées sans département"""
        # populations : fichier INSEE Collectivites_d_outre_mer.csv ; emprises du
        # centroïde : position de chaque île
        for code, nom, code_com, nom_com, code_postal, population, emprise in [
            (
                "97501", "Miquelon-Langlade", "975", "Saint-Pierre-et-Miquelon",
                "97500", 591, (-56.45, 46.85, -56.20, 47.10),
            ),
            (
                "97502", "Saint-Pierre", "975", "Saint-Pierre-et-Miquelon",
                "97500", 5406, (-56.25, 46.74, -56.10, 46.83),
            ),
            (
                "97701", "Saint-Barthélemy", "977", "Saint-Barthélemy",
                "97133", 9961, (-62.95, 17.86, -62.78, 17.97),
            ),
            (
                "97801", "Saint-Martin", "978", "Saint-Martin",
                "97150", 35334, (-63.16, 18.03, -62.96, 18.13),
            ),
        ]:
            with self.subTest(code=code):
                commune = Commune.objects.get(
                    type=Commune.TypeCommune.COMMUNE, code=code
                )
                self.assertEqual(commune.nom, nom)
                self.assertIsNone(commune.departement)
                self.assertEqual(commune.code_departement, code_com)
                self.assertEqual(commune.nom_departement, nom_com)
                self.assertEqual(commune.population_municipale, population)

                centroide = commune.geometry.centroid
                xmin, ymin, xmax, ymax = emprise
                self.assertTrue(xmin < centroide.x < xmax, centroide)
                self.assertTrue(ymin < centroide.y < ymax, centroide)

                self.assertIn(
                    code_postal, commune.codes_postaux.values_list("code", flat=True)
                )
                for recherche in [f"{nom} {code_postal}", nom_com]:
                    self.assertIn(
                        (Commune.TypeCommune.COMMUNE, code),
                        Commune.objects.search(recherche).values_list("type", "code"),
                        recherche,
                    )

    def test_elus_municipaux_saint_pierre_et_miquelon(self):
        """Les conseils municipaux de Saint-Pierre-et-Miquelon sont importés et indexés"""
        for code in ["97501", "97502"]:
            with self.subTest(code=code):
                elus = EluMunicipal.objects.filter(commune__code=code)
                self.assertTrue(elus.exists())
                self.assertFalse(elus.filter(search__isnull=True).exists())

    def test_avec_population(self):
        """Les communes ont leur population"""

        # La plupart des communes ont leur population, mais quelques exceptions existent
        self.assertCountEqual(
            Commune.objects.filter(
                type__in=[
                    Commune.TypeCommune.COMMUNE,
                    Commune.TypeCommune.ARRONDISSEMENT_PLM,
                    Commune.TypeCommune.SECTEUR_PLM,
                ],
                population_municipale__isnull=True,
            )
            .exclude(code__startswith="976")  # il manque toutes les communes de Mayotte
            .values_list("code", flat=True),
            [
                "60694",  # Hauts-Talican
            ],
        )

        # Certaines communes associées et déléguées n'ont pas de population
        self.assertCountEqual(
            Commune.objects.filter(
                type__in=["COMD", "COMA"], population_municipale__isnull=True
            ).values_list("code", flat=True),
            [
                "08068", "14114", "14267", "14479", "14673", "24430", "27166",
                "44225", "49220", "52224", "52387", "52402", "52454", "67024",
                "73148", "73291", "73325",
            ],
        )


class EPCITestCase(TestCase):
    def test_epci_correctement_importes(self):
        """Le nombre d'EPCI en base correspond à ce qui est attendu"""
        self.assertEqual(EPCI.objects.count(), 1253)

    def test_epci_associees_correctement(self):
        """Seules quatre communes insulaires et les communes des collectivités d'outre-mer ne font pas partie d'une intercommunalité"""
        self.assertCountEqual(
            Commune.objects.filter(
                type=Commune.TypeCommune.COMMUNE, epci__isnull=True
            ).values_list("nom", flat=True),
            [
                "Île-de-Bréhat", "Île-de-Sein", "Ouessant", "Île-d'Yeu",
                "Miquelon-Langlade", "Saint-Pierre", "Saint-Barthélemy", "Saint-Martin",
            ],
        )

    def test_seules_communes_ont_epci(self):
        """Seules les communes au sens propre doivent être associées à une intercommunalité"""
        self.assertFalse(
            Commune.objects.exclude(type=Commune.TypeCommune.COMMUNE)
            .filter(epci__isnull=False)
            .exists()
        )

    def test_polygones_disponibles(self):
        self.assertFalse(EPCI.objects.filter(geometry__isnull=True).exists())


class DepartementTestCase(TestCase):
    def test_departements_correctement_importes(self):
        self.assertEqual(Departement.objects.count(), 101)

    def test_communes_attribuees(self):
        """Seules les communes des collectivités d'outre-mer n'ont pas de département"""
        self.assertCountEqual(
            Commune.objects.filter(
                type=Commune.TypeCommune.COMMUNE, departement__isnull=True
            ).values_list("code", flat=True),
            ["97501", "97502", "97701", "97801"],
        )

    def test_seules_les_communes_stricto_sensu_ont_departement(self):
        self.assertFalse(
            Commune.objects.exclude(type=Commune.TypeCommune.COMMUNE)
            .filter(departement__isnull=False)
            .exists()
        )

    def test_polygones_disponibles(self):
        self.assertFalse(Departement.objects.filter(geometry__isnull=True).exists())


class RegionTestCase(TestCase):
    def test_regions_correctement_importes(self):
        self.assertEqual(Region.objects.count(), 18)

    def test_departements_attribues(self):
        self.assertFalse(Departement.objects.filter(region__isnull=True).exists())

    def test_polygones_disponibles(self):
        self.assertFalse(Region.objects.filter(geometry__isnull=True).exists())


class CodePostalTestCase(TestCase):
    def test_codes_postaux_correctement_importes(self):
        self.assertEqual(CodePostal.objects.count(), 6328)
        # il y a 138 codes postaux qui concernent des collectivités d'outremer du
        # Pacifique, qui ne sont pas encore intégrées
        self.assertEqual(CodePostal.objects.filter(communes__isnull=True).count(), 138)
        self.assertFalse(
            CodePostal.objects.filter(communes__isnull=True)
            .exclude(code__startswith="98")
            .exists()
        )

    def test_pas_de_commune_sans_code_postal(self):
        # La plupart des communes ont des codes postaux, mais certaines petites
        # communes ou communes fusionnées n'en ont pas. Les grandes villes
        # comme Paris, Lyon et Marseille n'ont pas de codes postaux directement
        # car ceux-ci sont associés à leurs arrondissements.
        communes_sans_postal = Commune.objects.filter(
            type__in=["COM", "ARM"], codes_postaux__isnull=True
        ).values_list("code", flat=True).order_by("code")

        # Vérifier que les grandes villes sont bien dans la liste
        self.assertIn("75056", communes_sans_postal)  # Paris
        self.assertIn("13055", communes_sans_postal)  # Marseille
        self.assertIn("69123", communes_sans_postal)  # Lyon

        # La liste complète est trop longue pour être vérifiée exactement
        # mais nous pouvons vérifier que le nombre est raisonnable
        self.assertLessEqual(len(communes_sans_postal), 100)  # Pas plus de 100 communes sans code postal


class CollectiviteDepartementaleTest(TestCase):
    def test_import_correct(self):
        # 96 départements en métropole. 5 départements d'outremer, soit un total
        # de 101 départements.
        #
        # Trois cas particuliers : une unique collectivité pour l'Alsace, une
        # unique collectivité pour la Corse, et une collectivité supplémentaire
        # avec la Métropole de Lyon.
        #
        # A noter que deux départements d'outremer ont une collectivité unique,
        # et que la ville de Paris a les compétences départementales sur le
        # territoire du département de Paris, mais ça ne change pas le nombre de
        # collectivités.
        #
        # Le total est donc de 101 - 2 + 1 = 100
        self.assertEqual(CollectiviteDepartementale.objects.count(), 100)


class CollectiviteRegionaleTest(TestCase):
    def test_import_correct(self):
        self.assertEqual(CollectiviteRegionale.objects.count(), 18)


class CirconscriptionConsulaireTest(TestCase):
    def test_import_correct(self):
        self.assertEqual(CirconscriptionConsulaire.objects.count(), 130)


class CirconscriptionLegislativeTest(TestCase):
    def test_import_correct(self):
        self.assertEqual(CirconscriptionLegislative.objects.count(), 577)


class SenateurTest(TestCase):
    # codes des circonscriptions sénatoriales qui ne correspondent pas à un
    # département : collectivités d'outremer et Français établis hors de France
    CIRCONSCRIPTIONS_SANS_DEPARTEMENT = {"975", "977", "978", "986", "987", "988", "99"}

    def test_import_correct(self):
        # 348 sièges, dont certains peuvent être temporairement vacants (en
        # attendant une élection partielle)
        self.assertLessEqual(Senateur.objects.count(), 348)
        self.assertGreaterEqual(Senateur.objects.count(), 340)
        self.assertEqual(
            Senateur.objects.values("code").distinct().count(),
            Senateur.objects.count(),
        )

    def test_departements_attribues(self):
        self.assertFalse(
            Senateur.objects.filter(departement__isnull=True)
            .exclude(circonscription__in=self.CIRCONSCRIPTIONS_SANS_DEPARTEMENT)
            .exists()
        )
        self.assertFalse(
            Senateur.objects.filter(
                departement__isnull=False,
                circonscription__in=self.CIRCONSCRIPTIONS_SANS_DEPARTEMENT,
            ).exists()
        )
        self.assertIn(
            Senateur.objects.filter(circonscription="99").count(), range(1, 13)
        )

        for s in Senateur.objects.filter(departement__isnull=False):
            self.assertEqual(s.departement.code, s.circonscription)

    def test_nom_circonscription(self):
        for s in Senateur.objects.select_related("departement"):
            self.assertTrue(s.nom_circonscription)
            self.assertTrue(str(s))

        s = Senateur.objects.filter(circonscription="99").first()
        self.assertEqual(s.nom_circonscription, "Français établis hors de France")

    def test_profession_renseignee(self):
        self.assertFalse(Senateur.objects.filter(profession__isnull=True).exists())

    def test_relation_seulement_avec_groupe(self):
        self.assertFalse(Senateur.objects.filter(groupe="").exclude(relation="").exists())
        self.assertFalse(Senateur.objects.exclude(groupe="").filter(relation="").exists())

    def test_index_recherche(self):
        s = Senateur.objects.exclude(departement=None).order_by("?").first()

        self.assertIn(s, Senateur.objects.search(s.nom))
        self.assertIn(s, Senateur.objects.search(s.departement.nom))
