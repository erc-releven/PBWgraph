import config
import unittest
from collections import Counter, defaultdict
from functools import reduce
from hashlib import sha256
from typing import cast
from rdflib import RDF, Literal, Namespace, URIRef
from rdflib.exceptions import UniquenessError
from rdflib.plugins.stores import sparqlstore
from RELEVEN import PBWstarConstants, graphimportSTAR
from sqlalchemy.exc import DatabaseError
from tempfile import NamedTemporaryFile


def pburi(x):
    return f"https://pbw2016.kdl.kcl.ac.uk/person/{x}/"


def count_result(res):
    return reduce(lambda x, y: x + 1, res, 0)


def make_uri(*hash_values):
    """Calculate a URI using the deterministic hashing policy.

    Multiple hash values are joined with " / " and hashed using SHA256,
    truncated to the first 36 characters.
    """
    if not hash_values:
        raise ValueError("At least one hash value required")

    _hash_values = map(lambda x: str(x).strip().lower(), hash_values)
    hash_value = " / ".join(_hash_values).encode("utf8")

    digest = sha256(hash_value).hexdigest()
    segment = digest[:36]

    namespace = Namespace("https://r11.eu/rdf/resource/")
    return namespace[segment]


# noinspection PyUnresolvedReferences
class GraphImportTests(unittest.TestCase):
    graphdriver = None
    constants = None
    # Data keys are gender, identifier (appellation), second-name appellation, alternate-name appellation,
    # death, ethnicity, religion, societyrole, legalrole, language, kinship, possession
    td_people = {
        'Anna 62': {'gender': ['Female'], 'identifier': 'Ἄννα Κομνηνή',
                    'descriptor': 'Anna Komnene, daughter of Alexios I and historian',
                    'expected_uri': make_uri('Anna 62', 'https://pbw2016.kdl.kcl.ac.uk/'),
                    'secondname': {'Κομνηνοῦ': {'count': 2}},
                    'death': {'count': 1, 'dated': 0},
                    'religion': {'Christian': ['Georgios 25002']},
                    'legalrole': {'Basilis': 1, 'Basilissa': 1, 'Kaisarissa': 4},
                    'occupation': {'Pansebastos sebaste': 1, 'Porphyrogennetos': 6},
                    'kinship': {'daughter': ['Alexios 1', 'Eirene 61'],
                                'sister': ['Ioannes 2', 'Maria 146'],
                                'wife': ['Nikephoros 117'],
                                'sister-in-law': ['Nikephoros 178'],
                                'niece': ['Ioannes 65', 'Isaakios 61', 'Michael 121'],
                                'aunt': ['Manuel 1'],
                                'daughter (eldest)': ['Eirene 61'],
                                'fiancée': ['Konstantinos 62'],
                                'granddaughter': ['Anna 61', 'Ioannes 63', 'Maria 62'],
                                'kin': ['Michael 7'],
                                'mother': ['Alexios 17005', 'Andronikos 118', 'Eirene 25003', 'Konstantinos 285',
                                           'Maria 171']},
                    'maybe': ['']
                    },
        'Anna 64': {'gender': ['Female'], 'identifier': 'τῆς κουροπαλατίσσης Ἄννης',
                    'descriptor': 'Anna the kouropalatissa, mother of Nikephoros Bryennios the usurper',
                    'expected_uri': make_uri('Anna 64', 'https://pbw2016.kdl.kcl.ac.uk/'),
                    'occupation': {'Kouropalatissa': 1},
                    'kinship': {'grandmother': ['Anonymus 61'],
                                'mother': ['Ioannes 61', 'Nikephoros 62']}},
        'Anna 101': {'gender': ['Female'], 'identifier': 'Ἄννα',
                     'descriptor': 'Anna, daughter of Konstantinos X',
                     'expected_uri': make_uri('Anna 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                     'altname': {'Ἀρετῆς': {'count': 1, 'source': 'Michel Psellos, Chronographie, 2 vols., Paris 1967'}},
                     'occupation': {'Nun': 1},
                     'kinship': {'daughter': ['Eudokia 1', 'Konstantinos 10']},
                     'maybe': ['']},
        'Anna 102': {'gender': ['Female'], 'identifier': ' Ἄννῃ',
                     'descriptor': 'Anna, wife of Eustathios Boilas',
                     'expected_uri': make_uri('Anna 102', 'https://pbw2016.kdl.kcl.ac.uk/'),
                     'death': {'count': 1, 'dated': 0}, 'occupation': {'Nun': 1},
                     # 'location': {'Cappadocia|https://pleiades.stoa.org/places/628949': 1},
                     'kinship': {'wife': ['Eustathios 105'],
                                 'mother': ['Romanos 106']}},
        'Apospharios 101': {'gender': ['Male'], 'identifier': ' Ἀποσφάριον',
                            'descriptor': 'Apospharios, slave of Eustathios Boilas',
                            'expected_uri': make_uri('Apospharios 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                            'legalrole': {'Slave': 1},
                            'kinship': {'husband': ['Selegno 101']}},
        'Bagrat 101': {'gender': ['Male'], 'identifier': 'τῷ Παγκρατίῳ بقراط بن جرجس',
                       'descriptor': 'Bagrat IV, king of Georgia',
                       'expected_uri': make_uri('Bagrat 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                       'legalrole': {'King': 3, 'Kouropalates': 2, 'Sebastos': 1},
                       'location': {'Abchasia|https://www.geonames.org/6643410': 5,
                                    # 'Iberia (Kartli)': 2,
                                    'Caucasus|https://pleiades.stoa.org/places/863766': 1,
                                    'Svanetia|https://www.geonames.org/611804': 1,
                                    'Phasis (Abchasia)|https://pleiades.stoa.org/places/857275': 1,
                                    # 'Lazika': 1,
                                    'Trebizond|https://pleiades.stoa.org/places/857359': 1,
                                    'Constantinople|https://pleiades.stoa.org/places/520998': 1},
                       'kinship': {'son': ['Anonyma 6003', 'Georgios 105', 'Maria 103'],
                                   'husband': ['Helena 104'], 'father': ['Maria 61']}},
        'Balaleca 101': {'gender': ['Male'], 'identifier': 'Βαλαλεχα',
                         'descriptor': 'Balaleca, Georgian monk on Athos (Iveron?)',
                         'expected_uri': make_uri('Balaleca 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                         'language': 'Georgian'},
        'Gagik 101': {'gender': ['Male'], 'identifier': 'Κακίκιος',
                      'descriptor': 'Gagik II, king of Armenia',
                      'expected_uri': make_uri('Gagik 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                      # Archon should be 1 but is 2 in production, because one of the two factoids had a
                      # geographical designation but they have the same authority and source string.
                      'legalrole': {'Archon': 2, 'King': 1, 'Magistros': 1},
                      'locations': {'Ani|https://pleiades.stoa.org/places/874322': 8,
                                    'Armenia|https://pleiades.stoa.org/places/874350': 3,
                                    'Constantinople|https://pleiades.stoa.org/places/520998': 3,
                                    'Cappadocia|https://pleiades.stoa.org/places/628949': 1,
                                    # 'Charsianon': 1,
                                    'Lykandos (eastern Anatolia)|https://pleiades.stoa.org/places/629028': 1,
                                    # 'Surmarhi': 1,
                                    'Melitene|https://pleiades.stoa.org/places/629039': 1},
                      'kinship': {'son': ['Ashot 101'],
                                  'husband': ['Anonyma 158', 'Anonyma 159'],
                                  'son (in fact, nephew)': ['Ioannes 106']},
                      'possession': {'villages yielding a high income in Cappadocia, Charsianon and Lykandos':
                                         ['Ioannes 110', '437.28-29', 'χωρία πολυπρόσοδα κατά τε Καππαδοκίαν καὶ '
                                                                      'τὸν Χαρσιανὸν καὶ τὸν Λικανδὸν εἰληφώς'],
                                     'Estates much poorer than Ani and its territory':
                                         ['Aristakes 101', '63.8-9 (55)', 'տեղիս...զոր յոյժ պակաս էր ըստ արժէից Անւոյ '
                                                                          'և այլ աշխարհին']}},
        'Herve 101': {'gender': ['Male'], 'identifier': 'Ἐρβέβιον τὸν Φραγγόπωλον',
                      'descriptor': 'Hervé Phrangopoulos/Frankopoulos',
                      'expected_uri': make_uri('Herve 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                      'secondname': {'Φραγγόπωλον': {'count': 2}},
                      'ethnicity': {'Norman': 1},
                      'legalrole': {'Stratelates': 1, 'Vestes': 1, 'Magistros': 1},
                      'location': {# 'Dagarabe|': 1,
                                   # 'Orient|': 1,
                                   'Medeia|https://pleiades.stoa.org/places/903080': 1,
                                   'Chliat|https://www.geonames.org/325103': 1
                                   },
                      'possession': {'House at Dagarabe in Armeniakon':
                                         ['Ioannes 110', '485.52',
                                          'ἐν τῇ κατὰ τὸν Ἀρμενιακὸν οἰκίᾳ αὐτοῦ, τῇ Δαγαράβῃ']}},
        'Ioannes 62': {'gender': ['Male'], 'identifier': 'Ἰωάννης',
                       'descriptor': 'Ioannes Doukas, kaisar',
                       'expected_uri': make_uri('Ioannes 62', 'https://pbw2016.kdl.kcl.ac.uk/'),
                       'secondname': {'Δούκα': {'count': 6}},
                       'altname': {'Ἰγνάτιος': {'count': 1,
                                                'source': '“Commémoraisons des Comnènes dans le typikon liturgique du '
                                                          'monastère du Christ Philanthrope (ms. Panaghia Kamariotissa '
                                                          '29)”, Revue des études Byzantines 63 (2005), 41-69'}},
                       'death': {'count': 1, 'dated': 0},
                       'legalrole': {'Stratarches': 1, 'Kaisar': 21, 'Basileopator': 1, 'Strategos autokrator': 2,
                                     'Basileus': 3, 'Monk': 4},
                       'location': {'Constantinople: Hagia Sophia|https://pleiades.stoa.org/places/307220778': 1,
                                    'Constantinople|https://pleiades.stoa.org/places/520998': 6,
                                    'Dorylaion|https://pleiades.stoa.org/places/609367': 3,
                                    # 'Zompos': 4,
                                    # 'Sangarios (river)': 4,
                                    'Marmara|https://pleiades.stoa.org/places/511378': 3,
                                    # 'Constantinople: Great Palace': 5,
                                    # 'Constantinople: Agora (Forum of Constantine?)': 1,
                                    # 'Constantinople: Great Palace, Chrysotriklinos': 1,
                                    # 'Piperoudion (Kyperoudes, on Bosporos)': 1,
                                    'Chrysopolis (Bithynia)|https://pleiades.stoa.org/places/520995': 1,
                                    # 'Bithynia': 3,
                                    # 'Asia Minor': 1,
                                    'Bosporos|https://pleiades.stoa.org/places/520977': 1,
                                    # 'Asia': 2,
                                    'Sophon, Mount (Bithynia)|https://pleiades.stoa.org/places/511422': 1,
                                    'Phrygia|https://pleiades.stoa.org/places/609502': 1,
                                    # "Princes' Islands: Tragonesion": 1,
                                    # 'Constantinople: Blachernai': 1,
                                    # 'Choirobakchoi': 1,
                                    # 'Moroboundou': 1,
                                    'Edessa (Rohas, Mesopotamia)|https://pleiades.stoa.org/places/658457': 1,
                                    'Antioch (on the Orontes)|https://pleiades.stoa.org/places/658381': 2},
                       'kinship': {'brother': ['Konstantinos 10'],
                                   'husband': ['Eirene 20117'],
                                   'uncle': ['Andronikos 62', 'Konstantios 61', 'Michael 7'],
                                   'father': ['Andronikos 61', 'Konstantinos 61'],
                                   'father-in-law': ['Maria 62'],
                                   'grandfather': ['Eirene 61', 'Ioannes 65', 'Michael 121'],
                                   'nephew (son of brother)': ['Michael 7'],
                                   'relative by marriage': ['Nikephoros 101']
                                   },
                       'possession': {
                           'Palace in Bithynia at foot of Mount Sophon':
                               ['Nikephoros 117', '173.7-8, 179.15', 'περὶ Βιθυνίαν, ἵναπερ τὰ βασίλεια τοῦ καίσαρος '
                                                                     'ἦν...περὶ τοὺς τοῦ Σόφωνος πρόποδας']},
                       'maybe': ['Ioannes, protoproedros and doux of Antioch']},
        'Ioannes 68': {'gender': ['Eunuch'], 'identifier': 'τοῦ Ὀρφανοτρόφου',
                       'descriptor': 'Ioannes the Orphanotrophos, brother of Michael IV',
                       'expected_uri': make_uri('Ioannes 68', 'https://pbw2016.kdl.kcl.ac.uk/'),
                       'death': {'count': 4, 'dated': 1},
                       'legalrole': {'Praipositos': 1, 'Orphanotrophos': 12, 'Synkletikos': 1, 'Monk': 7},
                       'location': {# 'Constantinople: Blachernai': 4,
                                    'Myra (Lycia)|https://pleiades.stoa.org/places/639005': 1,
                                    'Myra (Lycia): Hagios Nikolaos|https://www.geonames.org/8077562': 1,
                                    # 'Constantinople: Great Palace': 5,
                                    # 'Peloponnesos': 1,
                                    'Hellas|https://pleiades.stoa.org/places/1001896': 1,
                                    # 'Monobatai': 2,
                                    'Mitylene|https://pleiades.stoa.org/places/550763': 3,
                                    # 'Marykatou Chorion (Bithynia)': 1,
                                    'Constantinople|https://pleiades.stoa.org/places/520998': 2},
                       'occupation': {'Beggar': 1, 'Servant': 1},
                       'kinship': {'brother': ['Georgios 106', 'Konstantinos 64', 'Maria 104', 'Michael 4',
                                               'Niketas 104', 'Stephanos 101'],
                                   'uncle': ['Michael 5'], 'uncle (maternal)': ['Michael 5'],
                                   'brother (first)': ['Michael 4'],
                                   'cousin of parent': ['Konstantinos 9101'],
                                   'kin': ['Konstantinos 9101']},
                       'maybe': ['orphanotrophos']
                       },
        'Ioannes 101': {'gender': ['Male'], 'identifier': 'Ἰωάννην',
                        'descriptor': 'Ioannes of Lampe, monk and archbishop of all Bulgaria',
                        'expected_uri': make_uri('Ioannes 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                        'death': {'count': 1, 'dated': 0},
                        'legalrole': {'Archbishop': 3, 'Monk': 3},
                        # 'location': {'Bulgaria|': 3,
                        #              'Lampe (Phrygia)|': 1}
                        'maybe': ['archbishop of Ohrid in 1078']
                        },
        'Ioannes 102': {'gender': ['Eunuch'], 'identifier': 'Ἰωάννην',
                        'descriptor': 'Ioannes, metropolitan of Side [1079, 1082, 1094]',
                        'expected_uri': make_uri('Ioannes 102', 'https://pbw2016.kdl.kcl.ac.uk/'),
                        # Metropolitan should be 12 but is 13 currently in production, because it erroneously
                        # included an out-of-scope letter of Theophylact of Ohrid
                        'legalrole': {'Bishop': 1, 'Metropolitan': 12, 'Protoproedros': 1, 'Hypertimos': 2,
                                      'Protoproedros of the protosynkelloi': 2, 'Protosynkellos': 2},
                        # 'location': {'Side|': 14, 'Constantinople: Blachernai|': 1},
                        'maybe': ['Ioannes, metropolitan of Side [1079, 1082, 1094]']
                        },
        'Ioannes 110': {'gender': ['Male'], 'identifier': 'Ἰωάννου...τοῦ Σκυλίτζη',
                        'descriptor': 'Ioannes Skylitzes, historian',
                        'expected_uri': make_uri('Ioannes 110', 'https://pbw2016.kdl.kcl.ac.uk/'),
                        'legalrole': {'Megas droungarios of the vigla': 1, 'Kouropalates': 1}},
        'Konstantinos 62': {'gender': ['Male'], 'identifier': 'Κωνσταντίνῳ',
                            'descriptor': 'Konstantinos Doukas porphyrogennetos, son of Michael VII',
                            'expected_uri': make_uri('Konstantinos 62', 'https://pbw2016.kdl.kcl.ac.uk/'),
                            'secondname': {'Δούκα': {'count': 1,
                                                     'source': 'Annae Comnenae Alexias, Corpus fontium historiae '
                                                               'Byzantinae 40/1, Berlin – New York 2001'}},
                            'death': {'count': 2, 'dated': 0},
                            'legalrole': {'Basileus': 3, 'Basileus (co-emperor)': 3},
                            # 'location': {'Constantinople: Blachernai|': 2, 'Constantinople: Mangana|': 1},
                            'occupation': {'Porphyrogennetos': 5},
                            'kinship': {'son': ['Maria 61', 'Michael 7'],
                                        'fiancé': ['Anna 62'],
                                        'grandson': ['Konstantinos 10'],
                                        'husband (betrothed)': ['Helena 101'],
                                        'husband (proposed)': ['Helena 101'],
                                        'son (only)': ['Maria 61'],
                                        'son-in-law': ['Alexios 1', 'Eirene 61']},
                            'possession': {
                                'An estate, Pentegostis, near Serres, with excellent water and buildings to house the '
                                'imperial entourage':
                                    ['Eustathios 20147', '269.60-62',
                                     'ἀγρὸν ... ὕδασι ψυχροῖς καὶ ποτίμοις κατάρρυτον καὶ ἀποχρῶντα οἰκήματα ἔχοντα '
                                     'πρὸς τὴν βασιλέως ὑποδοχήν']}},
        'Konstantinos 64': {'gender': ['Eunuch'], 'identifier': 'Κωνσταντῖνος',
                            'descriptor': 'Konstantinos, brother of Michael IV',
                            'expected_uri': make_uri('Konstantinos 64', 'https://pbw2016.kdl.kcl.ac.uk/'),
                            'altname': {'Θεοδώρῳ': {'count': 1, 'source': '“Βυζαντινὰ χρυσόβουλλα καὶ πιττάκια”,'
                                                                          ' Ἐκκλησιαστικὴ Ἀλήθεια 4 (1883-84) 431'}},
                            'death': {'count': 1, 'dated': 0},
                            'legalrole': {'Domestikos of the eastern tagmata': 1, 'Nobelissimos': 7, 'Praipositos': 1,
                                          'Domestikos of the scholai': 1, 'Proedros': 1, 'Vestarches': 1,
                                          'Domestikos': 4, 'Megas domestikos': 2, 'Doux': 4, 'Patrikios': 1, 'Monk': 2,
                                          'Domestikos of the scholai of Orient': 1,
                                          'Domestikos of the scholai of the East': 1},
                            'location': {'Antioch (on the Orontes)|https://pleiades.stoa.org/places/658381': 5,
                                         'Edessa (Rohas, Mesopotamia)|https://pleiades.stoa.org/places/658457': 2,
                                         # 'Constantinople: Great Palace': 4,
                                         'Constantinople|https://pleiades.stoa.org/places/520998': 5,
                                         # 'Opsikion': 1,
                                         # 'Constantinople: Stoudios': 8,
                                         # 'Constantinople: Peribleptos': 1,
                                         # 'Constantinople: Sigma': 5,
                                         # 'Constantinople: Holy Apostles': 1,
                                         # 'Samos (Aegean)': 1,
                                         # 'Constantinople: Agora (Forum of Constantine?)': 1,
                                         'Constantinople: Hippodrome|https://pleiades.stoa.org/places/773739435': 1,
                                         # 'Constantinople: Dios (Stoudios?)': 1,
                                         # 'Syria': 1,
                                         # 'Orient': 2
                                         },
                            'occupation': {'Beggar': 1},
                            'kinship': {'brother': ['Ioannes 68', 'Michael 4'], 'uncle': ['Michael 5']},
                            'possession': {
                                'Estates in Opsikion where he was banished by <Zoe 1>':
                                    ['Ioannes 110', '416.77', 'ἐν τοῖς τοῦ Ὀψικίου κτήμασιν αὐτοῦ'],
                                'A house with a cistern near the Holy Apostles (in Constantinople)':
                                    ['Ioannes 110', '422.18', 'τῷ κατὰ τοὺς ἁγίους ἀποστόλους οἴκῳ αὐτοῦ']},
                            'maybe': ['unidentified brother of Michael IV']},
        'Konstantinos 101': {'gender': ['Male'], 'identifier': 'Κωνσταντῖνος ὁ Διογένης',
                             'descriptor': 'Konstantinos Diogenes, father of Romanos IV',
                             'expected_uri': make_uri('Konstantinos 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                             'secondname': {'Διογένης': {'count': 6}},
                             'death': {'count': 2, 'dated': 0},
                             'legalrole': {'Doux': 4, 'Patrikios': 2, 'Strategos': 3, 'Archon': 1, 'Monk': 1},
                             'location': {# 'Sirmium': 3,
                                          # 'Bulgaria': 2,
                                          'Danube|https://pleiades.stoa.org/places/226577': 2,
                                          'Thessalonike|https://pleiades.stoa.org/places/491741': 1,
                                          # 'Thrakesion': 1,
                                          'Constantinople|https://pleiades.stoa.org/places/520998': 1,
                                          # 'Constantinople: Stoudios': 1,
                                          'Illyricum|https://pleiades.stoa.org/places/481865': 2,
                                          # 'Constantinople: Blachernai': 1,
                                          # 'Serbia': 1
                                          },
                             'kinship': {'husband': ['Anonyma 108'],
                                         'father': ['Romanos 4'],
                                         'husband of niece': ['Romanos 3'],
                                         'nephew (by marriage)': ['Romanos 3']}},
        'Konstantinos 102': {'gender': ['Male'], 'identifier': 'Κωνσταντίνῳ',
                             'descriptor': 'Konstantinos Bodin, king of Duklja',
                             'expected_uri': make_uri('Konstantinos 102', 'https://pbw2016.kdl.kcl.ac.uk/'),
                             'secondname': {'Βοδίνῳ': {'count': 3}},
                             'altname': {'Πέτρον ἀντὶ Κωνσταντίνου μετονομάσαντες':
                                             {'count': 1,
                                              'source': 'Ἡ συνέχεια τῆς Χρονογραφίας τοῦ Ἰωάννου Σκυλίτση (Ioannes '
                                                        'Skylitzes Continuatus), Ἑταιρεία Μακεδονικῶν Σπουδῶν, Ιδρυμα '
                                                        'Μελετῶν Χερσονήσου τοῦ Αἵμου 105, Thessalonike (1968) 103-186'}
                                         },
                             'legalrole': {'King': 2, 'Basileus': 1},
                             'location': {'Prizren|https://www.geonames.org/786712': 1,
                                          # 'Bulgaria': 1,
                                          # 'Nis (Naissus)': 1,
                                          'Daonion (Thrace)|https://www.geonames.org/746398': 1,
                                          # 'Constantinople: Sergios and Bakchos': 1,
                                          'Antioch (on the Orontes)|https://pleiades.stoa.org/places/658381': 1,
                                          # 'Dalmatia': 1
                                          },
                             'kinship': {'son': ['Michael 101'], 'father': ['Georgios 20253']}},
        'Konstantinos 110': {'gender': ['Male'], 'identifier': 'Κωνσταντῖνος',
                             'descriptor': 'Konstantinos, nephew of Michael IV',
                             'expected_uri': make_uri('Konstantinos 110', 'https://pbw2016.kdl.kcl.ac.uk/'),
                             'legalrole': {'Patrikios': 1},
                             'location': {'Thessalonike|https://pleiades.stoa.org/places/491741': 1},
                             'kinship': {'nephew': ['Michael 4']},
                             'maybe': ['doux of Thessalonike in 1040']},
        'Liparites 101': {'gender': ['Male'], 'identifier': 'τοῦ Λιπαρίτου قاريط ملك الابخاز',
                          'descriptor': 'Liparit IV, duke of Trialeti',
                          'expected_uri': make_uri('Liparites 101', 'https://pbw2016.kdl.kcl.ac.uk/'),
                          'ethnicity': {'Georgian': 2},
                          'legalrole': {'Lord of part of the Iberians': 1},
                          # 'location': {'Iberia (Kartli)': 1,
                          #              'Meschia (Georgia)': 1,
                          #              'Kastrokome': 1,
                          #              'Iberia (theme)': 1}
                          }
    }

    # Boulloterion URIs follow the pattern: make_uri("Boulloterion title", "https://r11.eu/")
    # where the boulloterion title is f"Boulloterion of {boulloterion.title}" from the database
    # To add expected_uri fields, the database title field must be queried for each boulloterionKey
    td_boulloterions = {
        112: {'identifier': 'Boulloterion of Konstantinos, proedros domestikos of the scholai of the Orient and doux of Antioch',
              'inscription': 'Κωνσταντῖνος πρόεδρος δομέστικος / τῶν σχολῶν τῆς ᾿Ανατολῆς καὶ δοὺξ ᾿Αντιοχείας',
              'seals': {'1008-8-2706': 'Vienna, private collection of Prof. Werner Seibt'}, 'sources': {
                'Seibt, BBÖ I': 'W. Seibt, Die byzantinischen Bleisiegel in Österreich I. Teil, Kaiserhof, Vienna 1978 [reviewed by V. Šandrovskaja and I.V.Sokolova in Byzantinoslavica 41 (1980), 251-255]',
                'Wassiliou - Seibt BBÖ II ': 'A.-K. Wassiliou - W. Seibt, Die byzantinischen Bleisiegel in Österreich, 2. Teil: Zentral- und Provinzialverwaltung, Vienna 2003'}},
        114: {'identifier': 'Boulloterion of Ignatios Kaisar, monk (type 1)',
              'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ / ᾿Ιγνατίῳ μοναχῷ τῷ καίσαρι',
              'auth': 'Jeffreys, Michael J.; Karágiṓrgou, ́Olga',
              'seals': {'21-398-187': 'Vienna, Kunsthistorisches Museum, Münzkabinett',
                        '29-1084-188': 'Cambridge, Mass., Fogg Art Museum',
                        '14-260-189': 'Athens, Nomismatikon Mouseion, Main collection',
                        '1004-0-190': 'Private collection: Basel, G. Zacos (largely dispersed)',
                        '20-1952-191': 'St Petersburg, Hermitage',
                        '1027-0-8827': 'Unknown collection: details temporarily or permanently unavailable'}, 'sources': {
                'Seibt, BBÖ I': 'W. Seibt, Die byzantinischen Bleisiegel in Österreich I. Teil, Kaiserhof, Vienna 1978 [reviewed by V. Šandrovskaja and I.V.Sokolova in Byzantinoslavica 41 (1980), 251-255]',
                'Konstantopoulos, Nom. Mous.': 'K.M. Konstantopoulos, Byzantiaka molyvdoboulla tou en Athenais Ethnikou Nomismatikou Mouseiou, Athens 1917',
                'Laurent, Corpus V.2': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.2, L'Église, Paris 1965 [reviewed by V. Grumel in Byzantinische Zeitschrift 61 (1968), 129; W. Seibt in Byzantinoslavica 35 (1974), 73-84]",
                'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel',
                'Stavrakos': 'Ch. Stavrakos, Die byzantinischen Bleisiegel mit Familiennamen aus der Sammlung des Numismatischen Museums Athen, Wiesbaden 2000 [reviewed by Cl. Sode in Byzantinische Zeitschrift 95 (2002), 168-170 and J. Nesbitt in Speculum 77 (2002), 996-998]',
                'Iashvili - Seibt': 'I. Iashvili - W. Seibt, "Byzantinische Siegel aus Petra in Westgeorgien", Studies in Byzantine Sigillography 9, pp. 1-9'}},
        271: {'identifier': 'Boulloterion of Ioannes, monk and archbishop of all Bulgaria (type 1)',
              'inscription': 'Μήτηρ Θεοῦ. / Θεοτόκε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ μοναχῷ καὶ ἀρχιεπισκόπῳ πάσης Βουλγαρίας',
              'auth': 'Jeffreys, Michael J.; Karágiṓrgou, ́Olga',
              'seals': {'5-5308-463': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series',
                        '29-1035-464': 'Cambridge, Mass., Fogg Art Museum',
                        '1105-1642-471': 'Sale Catalogue: Hirsch 186 (May, 1995)'},
              'sources': {
                  'Nesbitt - Oikonomides I': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 1: Italy, North of the Balkans, North of the Black Sea, Washington D.C. 1991 [reviewed by W. Seibt in Byzantinische Zeitschrift 84/85 (1991), 548-5',
                  'Laurent, Corpus V.2': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.2, L'Église, Paris 1965 [reviewed by V. Grumel in Byzantinische Zeitschrift 61 (1968), 129; W. Seibt in Byzantinoslavica 35 (1974), 73-84]",
                  'Laurent, Corpus V.3': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.3, L'Église: Supplément, Paris 1972 [reviewed by W. Seibt in Byzantinoslavica 35 (1974), 73-84 and by N. Oikonomides in Speculum 49 (1974), 746-7]",
                  'Jordanov, Corpus I': 'I. Jordanov, Corpus of Byzantine Seals from Bulgaria, vol. 1: Byzantine Seals with Geographical Names, Sofia 2003 [reviewed by W. Seibt in Byzantinische Zeitschrift 98, 2005, pp. 129-133]'}},
        272: {'identifier': 'Boulloterion of Ioannes, monk and archbishop of all Bulgaria (type 2)',
              'inscription': '[Μήτηρ Θεοῦ]. / Θεοτόκε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ μοναχῷ καὶ ἀρχιεπισκόπῳ πάσης Βουλγαρίας',
              'seals': {'4-4701-465': 'Washington, Dumbarton Oaks Research Library and Collection: 55 series'}, 'sources': {
                  'Nesbitt - Oikonomides I': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 1: Italy, North of the Balkans, North of the Black Sea, Washington D.C. 1991 [reviewed by W. Seibt in Byzantinische Zeitschrift 84/85 (1991), 548-5'}},
        283: {'identifier': 'Boulloterion of Konstantinos Diogenes, (patrikios?) and strategos of Serbia',
              'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ Κωνσταντίνῳ / πατρικίῳ καὶ στρατηγῷ Σερβίας τῷ Διογένῃ',
              'seals': {'29-562-480': 'Cambridge, Mass., Fogg Art Museum'}, 'sources': {
                'Nesbitt - Oikonomides I': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 1: Italy, North of the Balkans, North of the Black Sea, Washington D.C. 1991 [reviewed by W. Seibt in Byzantinische Zeitschrift 84/85 (1991), 548-5',
                'Laurent, Serbie': 'V. Laurent, "La thème byzantine de Serbie au XIe siècle", Revue des Études Byzantines 15, 1957'}},
        1406: {'identifier': 'Boulloterion of Niketas, man of the kaisar',
               'inscription': '῾Ο ἅγιος Νικόλαος. / Κύριε βοήθει τῷ σῷ δούλῳ Νικήτᾳ καὶ ἀνθρώπῳ τοῦ εὐτυχεστάτου καίσαρος',
               'auth': 'Karágiṓrgou, ́Olga',
               'seals': {'1119-297-5297': 'Sale Catalogue: Spink: October 6, 1999'}, 'sources': {
                'Zacos II': 'G. Zacos, Byzantine Lead Seals II, compiled and edited by J.W. Nesbitt, Bern 1984 [reviewed by H. Hunger in Jahrbuch der Österreichischen Byzantinistik 36 (1986), 333-339 and by N. Oikonomides, "A propos d\'une nouvelle publication de sceaux byzantins", Re'}},
        2216: {'identifier': 'Boulloterion of (Ioannes), protoproedros metropolitan of Side',
               'inscription': 'Μιχαήλ. / ῞Ορα σφραγίδα πρωτοπροέδρου Σίδης',
               'auth': 'Jeffreys, Michael J.; Karágiṓrgou, ́Olga',
               'seals': {'29-1333-2607': 'Cambridge, Mass., Fogg Art Museum',
                         '5-194-2608': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series',
                         '4-4993-2609': 'Washington, Dumbarton Oaks Research Library and Collection: 55 series',
                         '14-143-2610': 'Athens, Nomismatikon Mouseion, Main collection',
                         '2-213-2611': 'Paris, Institut Français d’études byzantines',
                         '2-213-2612': 'Paris, Institut Français d’études byzantines',
                         '1012-0-9968': 'Étampes, Thierry collection'},
               'sources': {
                   'Nesbitt - Oikonomides II': 'J. Nesbitt and N. Oikonomides,  Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 2: South of the Balkans, the Islands, South of Asia Minor, Washington D.C. 1994 [reviewed by W. Seibt in Byzantinische Zeitschrift 90 (1997), 460-',
                   'Laurent, Corpus V.1': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.1, L'Église, Paris 1963 [reviewed by V. Grumel in Byzantinische Zeitschrift 59 (1966), 392-396 and by W. Seibt in Byzantinoslavica 35 (1974), 73-84]",
                   'Konstantopoulos, Nom. Mous.': 'K.M. Konstantopoulos, Byzantiaka molyvdoboulla tou en Athenais Ethnikou Nomismatikou Mouseiou, Athens 1917',
                   'Laurent, Corpus V.3': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.3, L'Église: Supplément, Paris 1972 [reviewed by W. Seibt in Byzantinoslavica 35 (1974), 73-84 and by N. Oikonomides in Speculum 49 (1974), 746-7]"}},
        2217: {'identifier': 'Boulloterion of Ioannes, metropolitan of Side and hypertimos',
               'inscription': 'Μιχαήλ. / Σφραγὶς προέδρου τῆς Σίδης ὑπερτίμου',
               'seals': {'5-1149-2613': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series',
                         '5-3647-2614': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series',
                         '21-249-2615': 'Vienna, Kunsthistorisches Museum, Münzkabinett',
                         '20-0-2616': 'St Petersburg, Hermitage'},
               'sources': {
                   'Nesbitt - Oikonomides II': 'J. Nesbitt and N. Oikonomides,  Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 2: South of the Balkans, the Islands, South of Asia Minor, Washington D.C. 1994 [reviewed by W. Seibt in Byzantinische Zeitschrift 90 (1997), 460-',
                   'Pančenko IRAIK 8': 'B.A. Pančenko, Kollekcii Russkago Archeologičeskago Instituta v Konstantinopolě. Katalog molivdovulov, Sofia 1908 (repr. from Izvestija Russkago Archeologičeskago Instituta v Konstantinopolě 8 (1903), 199-246)',
                   'Laurent, Corpus V.1': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.1, L'Église, Paris 1963 [reviewed by V. Grumel in Byzantinische Zeitschrift 59 (1966), 392-396 and by W. Seibt in Byzantinoslavica 35 (1974), 73-84]"}},
        2218: {'identifier': 'Boulloterion of Ioannes, metropolitan of Side and protosynkellos',
               'inscription': 'Μιχαήλ. / Κύριε βοήθει ᾿Ιωάννῃ μητροπολίτῃ Σίδης καὶ πρωτοσυγκέλλῳ',
               'auth': 'Jeffreys, Michael J.; Karágiṓrgou, ́Olga',
               'seals': {'4-4845-2617': 'Washington, Dumbarton Oaks Research Library and Collection: 55 series'}, 'sources': {
                'Laurent, Corpus V.3': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.3, L'Église: Supplément, Paris 1972 [reviewed by W. Seibt in Byzantinoslavica 35 (1974), 73-84 and by N. Oikonomides in Speculum 49 (1974), 746-7]",
                'Nesbitt - Oikonomides II': 'J. Nesbitt and N. Oikonomides,  Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 2: South of the Balkans, the Islands, South of Asia Minor, Washington D.C. 1994 [reviewed by W. Seibt in Byzantinische Zeitschrift 90 (1997), 460-'}},
        2566: {'identifier': 'Boulloterion of Ioannes, nobelissimos protovestiarios and megas domestikos of the scholai of Orient (type 2)',
               'inscription': 'Μιχαὴλ ὁ ᾿Αρχάγγελος | ὁ στρατηλάτης. | ῾Ο ἅγιος Δημήτριος. / Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ νωβελλισσίμῳ πρωτοβεστιαρίῳ καὶ μεγάλῳ δομεστίκῳ τῶν σχολῶν τῆς ᾿Ανατολῆς',
               'seals': {'5-3248-2914': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series'}, 'sources': {
                   'Laurent, Corpus II': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, II, L'administration centrale, Paris 1981 [reviewed by J. Nesbitt in Speculum 58 (1983), 771-772, and by W. Seibt in Jahrbuch der Österreichischen Byzantinistik 26 (1977), 325]",
                   'Nesbitt - Oikonomides III': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 3: West, Northwest and Central Asia Minor and the Orient, Washington D.C. 1996 [reviewed by W. Seibt in Byzantinische Zeitschrift 92 (1999), 538-54',
                   'Cheynet, Par St Georges': 'J.-Cl. Cheynet, Par St Georges, par St Michel, Travaux et Mémoires 14, 2002, pp. 114-134'}},
        2567: {'identifier': 'Boulloterion of Ioannes, nobelissimos protovestiarios and megas domestikos of the scholai of Orient (type 1)',
               'inscription': '῾Ο ᾿Αρχάγγελος Μιχαὴλ ὁ Χωνιάτης. / Κύριε βοήθει ᾿Ιωάννῃ νωβελλισσίμῳ πρωτοβεστιαρίῳ καὶ μεγάλῳ δομεστίκῳ τῶν σχολῶν τῆς ᾿Ανατολῆς',
               'seals': {'3-1085-2913': 'Washington, Dumbarton Oaks Research Library and Collection: 47 series'}, 'sources': {
                   'Laurent, Corpus II': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, II, L'administration centrale, Paris 1981 [reviewed by J. Nesbitt in Speculum 58 (1983), 771-772, and by W. Seibt in Jahrbuch der Österreichischen Byzantinistik 26 (1977), 325]",
                   'Nesbitt - Oikonomides III': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 3: West, Northwest and Central Asia Minor and the Orient, Washington D.C. 1996 [reviewed by W. Seibt in Byzantinische Zeitschrift 92 (1999), 538-54'}},
        2625: {'identifier': 'Boulloterion of Andronikos, protoproedros and strategos of Thrakesion, man of the kaisar (Ioannes) Doukas',
               'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ανδρονίκῳ πρωτοπροέδρῳ καὶ / στρατηγῷ τῶν Θρᾳκησίων τῷ ἀνθρώπῳ καίσαρος τοῦ Δούκα',
               'seals': {'5-1111-2661': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series'}, 'sources': {
                   'Nesbitt - Oikonomides III': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 3: West, Northwest and Central Asia Minor and the Orient, Washington D.C. 1996 [reviewed by W. Seibt in Byzantinische Zeitschrift 92 (1999), 538-54'}},
        2799: {'identifier': 'Boulloterion of Konstantinos, patrikios praipositos vestarches and domestikos of Orient',
               'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ Κωνσταντίνῳ πατρικίῳ / πραιποσίτῳ βεστάρχῃ καὶ δομεστίκῳ τῆ~ ᾿Ανατολῆ~',
               'seals': {'29-1498-2912': 'Cambridge, Mass., Fogg Art Museum'}, 'sources': {
                   'Nesbitt - Oikonomides III': 'J. Nesbitt and N. Oikonomides, Catalogue of Byzantine Seals at Dumbarton Oaks and in the Fogg Museum of Art 3: West, Northwest and Central Asia Minor and the Orient, Washington D.C. 1996 [reviewed by W. Seibt in Byzantinische Zeitschrift 92 (1999), 538-54',
                   'Wassiliou - Seibt BBÖ II ': 'A.-K. Wassiliou - W. Seibt, Die byzantinischen Bleisiegel in Österreich, 2. Teil: Zentral- und Provinzialverwaltung, Vienna 2003'}},
        2991: {'identifier': 'Boulloterion of Ioannes, monk and orphanotrophos (type 1)',
               'inscription': '῾Ο ἅγιος Νικόλαος. / ΙΒ Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ μοναχῷ καὶ ὀρφανοτρόφῳ',
               'seals': {'5-861-5401': 'Washington, Dumbarton Oaks Research Library and Collection: 58 series',
                         '29-2967-5402': 'Cambridge, Mass., Fogg Art Museum'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel',
                           'Nesbitt, Orphanotrophos': 'J. Nesbitt, "The orphanotrophos: some observations on the history of the office in the light of seals", Studies in Byzantine Sigillography 8 (2003), pp. 51-61'}},
        2992: {'identifier': 'Boulloterion of Ioannes, monk and orphanotrophos (type 2)',
               'inscription': '῾Ο ἅγιος Νικόλαος. / Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ μοναχῷ καὶ ὀρφανοτρόφῳ',
               'seals': {'1004-0-5403': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '20-2127-8893': 'St Petersburg, Hermitage'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel',
                           'Schlumberger, Sigillographie': "G. Schlumberger, Sigillographie de l'empire byzantin, Paris 1884",
                           'Schlumberger, Mélanges': "G. Schlumberger, Mélanges d'archéologie byzantine, Paris 1895 [= extract from Revue des Études grecques 2 (1889), 245-59; 4 (1891), 111-42 and 7 (1894), 319-336]",
                           'Stepanova, St Nicholas': 'E. Stepanova, "The image of St Nicholas on Byzantine seals", Studies in Byzantine Sigillography 9 (2006), pp. 185-195'}},
        2993: {'identifier': 'Boulloterion of Ioannes, monk and orphanotrophos (type 3)',
               'inscription': '῾Ο ἅγιος Νικόλαος. / Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ μοναχῷ καὶ ὀρφανοτρόφῳ',
               'seals': {'1004-0-5404': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-5405': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-5406': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-5407': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-5408': 'Private collection: Basel, G. Zacos (largely dispersed)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        2996: {'identifier': 'Boulloterion of Konstantinos nobelissimos',
               'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ Κωνσταντίνῳ / τῷ λαμπροτάτῳ νωβελλισίμῳ',
               'seals': {'1004-0-5413': 'Private collection: Basel, G. Zacos (largely dispersed)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        3000: {'identifier': 'Boulloterion of Ioannes Doukas, kaisar (type 1)',
               'inscription': 'Θεοτόκε βοήθει τῷ σῷ δούλῳ / ´᾿Ιωάννῃ τῷ εὐτυχεστάτῳ καίσαρι',
               'seals': {'1004-0-6777': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-6778': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-6779': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-6780': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '39-859-6782': 'Paris, Bibliotheque nationale'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        3001: {'identifier': 'Boulloterion of Ioannes Doukas, kaisar (type 2)',
               'inscription': 'Θεοτόκε βοήθει τῷ σῷ δούλῳ / ´᾿Ιωάννῃ τῷ εὐτυχεστάτῳ καίσαρι',
               'seals': {'1004-0-6781': 'Private collection: Basel, G. Zacos (largely dispersed)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        3002: {'identifier': 'Boulloterion of Ioannes Doukas, kaisar (type 3)',
               'inscription': 'Θεοτόκε βοήθει τῷ σῷ δούλῳ / ´᾿Ιωάννῃ τῷ εὐτυχεστάτῳ καίσαρι',
               'seals': {'1004-0-6783': 'Private collection: Basel, G. Zacos (largely dispersed)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        3003: {'identifier': 'Boulloterion of Ioannes Doukas, kaisar (type 4)',
               'inscription': 'Θεοτόκε βοήθει τῷ σῷ δούλῳ / ´᾿Ιωάννῃ τῷ εὐτυχεστάτῳ καίσαρι',
               'seals': {'1004-0-6784': 'Private collection: Basel, G. Zacos (largely dispersed)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        3004: {'identifier': 'Boulloterion of Ioannes Doukas, basileopator',
               'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ ᾿Ιωάννῃ / βασιλεοπάτορι τῷ Δούκα',
               'seals': {'1004-0-6785': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1004-0-6786': 'Private collection: Basel, G. Zacos (largely dispersed)',
                         '1055-43-9051': 'Khoury collection (largely purchased around Antioch and in Lebanon)'},
               'sources': {'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel',
                           'Cheynet, Collection Khoury': 'J.-Cl. Cheynet, Sceaux de la collection Khoury, Revue Numismatique 159, 2003, 419-456'}},
        4143: {'identifier': 'Boulloterion of Anna Komnene',
               'inscription': 'Δι᾿ εὐλάβειαν οὐ φέρει θείους τύπους / ῎Αννης Κομνηνῆς ἡ σφραγὶς ἀλλὰ στίχους',
               'seals': {'82-0-6052': 'Mordtmann collection'},
               'sources': {'Mordtmann, Komnenon': 'A. Mordtmann, "Molybdoboulla ton Komnenon", EPhS 13, Suppl.',
                           'Schlumberger, Sigillographie': "G. Schlumberger, Sigillographie de l'empire byzantin, Paris 1884",
                           'Schlumberger, Inédits 5': 'G. Schlumberger, "Sceaux byzantins inédits (Cinquième série)", Revue Numismatique 9 (1905), 321-354, nos. 204-295. ',
                           'Laurent, Bulles métriques': 'V. Laurent, Les bulles métriques dans la sigillographie byzantine, Athens 1932 [repr. from Hellenika 4 (1931), 191-228 (nos. 1-110) and 321-360 (nos. 111-224); Hellenika 5 (1932), 137-174 (nos. 225-331) and 389-420 (nos. 331a-423); Hellenika 6 (1933), 81-'}},
        4941: {'identifier': 'Boulloterion of Erbebios (Hervé?) Phrangopoulos, magistros vestes stratelates of Orient',
               'inscription': '῾Ο ἅγιος Πέτρος. / ῾Ερβεβίῳ μαγίστρῳ βέστῃ καὶ στρατηλάτῃ τῆς ᾿Ανατολῆς τῷ Φραγγοπώλῳ',
               'seals': {'1044-0-7419': 'USA (private collection)'}, 'sources': {
                'Braunlin - Nesbitt, Selections': 'M. Braunlin and J. Nesbitt, "Selections from a private collection of Byzantine bullae", Byzantion 68 (1998), 157-182'}},
        5253: {'identifier': 'Boulloterion of Georgius, son of king Bodin',
               'inscription': '῾Ο ἅγιος Γεώργιος. / Georgius regis Bodini filius',
               'seals': {'77-69-7860': 'Institute and Museum of Archaeology, Sofia',
                         '1013-0-7861': 'Bulgaria (private collection)'},
               'sources': {
                   'Jordanov, Corpus II': 'I. Jordanov, Corpus of Byzantine Seals from Bulgaria, vol. 2: Byzantine Seals with Family Names, Sofia 2006',
                   'Gerasimov, Georges': 'Gerasimov Th., "Un sceau en plomb de Georges, fils du roi Bodine". Studia Serdicensia 1, pp. 217-218',
                   'Jouroukova, Georgi Bodin': 'J. Jouroukova, "Nov oloven pečat na Georgi Bodin", Numizmatika 2, 8-13'}},
        6463: {'identifier': 'Boulloterion of Ignatios Kaisar (?), monk (type 2)',
               'inscription': 'Κύριε βοήθει τῷ σῷ δούλῳ / ᾿Ιγνατίῳ μοναχῷ τῷ Καίσαρι',
               'auth': 'Jeffreys, Michael J.; Karágiṓrgou, ́Olga',
               'seals': {'3-0-9707': 'Washington, Dumbarton Oaks Research Library and Collection: 47 series'}, 'sources': {
                'Laurent, Corpus V.2': "V. Laurent, Le Corpus des Sceaux de l'empire byzantin, V.2, L'Église, Paris 1965 [reviewed by V. Grumel in Byzantinische Zeitschrift 61 (1968), 129; W. Seibt in Byzantinoslavica 35 (1974), 73-84]",
                'Seibt, review of Laurent, Corpus V ': 'W. Seibt, review of Laurent, Corpus V, Byzantinoslavica 35 (1974), 73-84',
                'Seibt, BBÖ I': 'W. Seibt, Die byzantinischen Bleisiegel in Österreich I. Teil, Kaiserhof, Vienna 1978 [reviewed by V. Šandrovskaja and I.V.Sokolova in Byzantinoslavica 41 (1980), 251-255]',
                'Zacos - Veglery': 'G. Zacos and A. Veglery, Byzantine Lead Seals I, Basel'}},
        6798: {'identifier': 'Boulloterion of Konstantinos Diogenes, patrikios and strategos',
               'inscription': '[...] | Κύριε βοήθει / Κωνσταντίνῳ πατρικίῳ καὶ στρατηγῷ τῷ Διογένῃ',
               'seals': {'50-15178-10217': 'Regional Historical Museum, Shumen ',
                         '35-0-10218': 'Istanbul Archaological Musum'},
               'sources': {
                   'Jordanov - Zhekova, Shumen': 'I. Jordanov - Z. Zhekova, Catalogue of Medieval Seals at the Regional Historical Museum of Shumen, Shumen 2007'}}}

    spot_sources = {
        # Source with authorship factoid
        # The Chronographia was created, according to Michael, based on a source passage therein
        # That creation was by Michael, according to Michael, based on that same source passage
        # The Chronographia has an edition, according to the editor, based on the edition itself
        # The edition has a whole bunch of passages, according to the PBW editor (no source given)
        'psellos_chronographia': {
            'textid': 'Psellos: Chronographia',
            'text': 'Chronographia',
            'edition': 'Michel Psellos, Chronographie, 2 vols., Paris 1967',
            'author': 'Michael Psellos (named Konstantinos till tonsure in 1054)',
            'authority': 'Michael Psellos (named Konstantinos till tonsure in 1054)',
            'editor': 'Renauld, Émile',
            'pbwed': 'Whitby, Mary',
            'passages': 99,
            'apassage': {'label': Literal("Introduction 1-13"),
                         'P190': Literal('Χρονογραφία πονηθεῖσα ... ἱστοροῦσα τὰς πράξεις τῶν βασιλέων, ... καὶ ἕως τῆς ἀναρρήσεως Κωνσταντίνου τοῦ Δούκα', lang='grc')}
        },
        # Source with narrative factoid
        'praktikon_adam': {
            'textid': 'Patmos: Acts 50',
            'text': 'Praktikon of Adam notary',
            'edition': 'Βυζαντινὰ ἔγγραφα τῆς μονῆς Πάτμου 1. Αὐτοκρατορικά, 2. Δημοσίων λειτουργῶν, Athens 1980, 2.7-20',
            'author': 'Adam, domestikos of the sekreton of the euageis oikoi',
            'authority': 'Papacostas, Tassos',
            'editor': 'Nystazopoúlou-Pelekídou, María; Vranoúsīs, Léandros I.',
            'pbwed': 'Papacostas, Tassos',
            'passages': 3,
            'apassage': {'label': Literal("2.20.320-323"),
                         'P190': Literal('πιστωθὲν παρ ἐμοῦ ἐπεδόθη', lang='grc')}
        },

        # Source with author but no factoid
        'kecharitomene_typikon': {
            'textid': 'Kecharitomene',
            'text': 'Kecharitomene typikon',
            'edition': '“Le typikon de la Théotokos Kécharitôménè", Revue des Études Byzantines, 43 (1985), 5-165',
            'author': 'Eirene Doukaina, wife of Alexios I',
            'authority': 'Gautier, Paul',
            'editor': 'Gautier, Paul',
            'pbwed': 'Jeffreys, Michael J.',
            'passages': 5,
            'apassage': {'label': Literal("p. 137 l. 2087")}
        },

        # Source with author outside of PBW
        'yahya': {
            'textid': 'Yahya al-Antaki',
            'text': 'Ta’rikh Yahya ibn Said al-Antaki (The History of Yahya ibn Sa’id of Antioch)',
            'edition': 'Histoire de Yahya ibn Sa’id d’Antioche, Patrologia Orientalis 47.4 (no.212), Turnhout 1997',
            'author': 'Yaḥyā ibn Saʻīd al-Anṭākī',
            'authority': 'Kračkovskij, Ignati; Micheau, Françoise; Troupeau, Gérard',
            'editor': 'Kračkovskij, Ignati; Micheau, Françoise; Troupeau, Gérard',
            'pbwed': 'Munt, Harry; Osti, Letizia; Papacostas, Tassos',
            'passages': 5,
            'apassage': {'label': Literal('title page')}
        },

        # Source without author
        # There is no text creation recorded
        # The synodal decree has an edition, according to the editor, based on the edition itself
        # The edition has a passage, according to the PBW editor
        'synod_1094': {
            'textid': 'Synod of 1094',
            'text': 'Synodal decree of 1094',
            'edition': '“Le synode des Blachernes (fin 1094). Étude prosopographique”, Revue des Études Byzantines 29 (1971) 213-284',
            'editor': 'Gautier, Paul',
            'passages': 1,
            'pbwed': 'Papacostas, Tassos'
        },

        # Secondary source without primary text
        # There is no text recorded, nor text creation, nor R3 predicate
        # The expression was created, according to its authors, based on itself
        # The creation was by its authors, according to its authors, based on itself
        #
        'chris_philanth': {
            'textid': 'Christos Philanthropos, note',
            'edition': '“Commémoraisons des Comnènes dans le typikon liturgique du monastère du Christ Philanthrope (ms. Panaghia Kamariotissa 29)”, Revue des études Byzantines 63 (2005), 41-69',
            'editor': 'Rízou-Kouroúpou, Matoúla; Vannier, Jean-François',
            'passages': 14,
            'pbwed': 'Jeffreys, Michael J.'
        },

        # Source that we split into multiple sub-sources: Kleinchroniken #5
        # The text has no author but it does have an edition
        'kleinchroniken_5': {
            'textid': 'Kleinchroniken 5',
            'text': 'Short Chronicle #5',
            'edition': 'Die byzantinischen Kleinchroniken, 3 vols., Vienna 1975-1979, 54-56',
            'editor': 'Schreiner, Peter',
            'passages': 1,
            'pbwed': 'Papacostas, Tassos'
        }

    }

    source_composites = {
        'Iveron': {
            'citation': 'Actes d’Iviron, Actes de l’Athos XIV and XVI, Paris 1985-1990',
            'components': ['Iveron 28']},
        'Kleinchroniken': {
            'citation': 'Die byzantinischen Kleinchroniken, 3 vols., Vienna 1975-1979',
            'components': ['Kleinchroniken 5', 'Kleinchroniken 16']},
        'Patmos: Acts': {
            'citation': 'Βυζαντινὰ ἔγγραφα τῆς μονῆς Πάτμου 1. Αὐτοκρατορικά, 2. Δημοσίων λειτουργῶν, Athens 1980',
            'components': ['Patmos: Acts 50']},
    }

    # Helper functions
    def check_class(self, uri, ocl):
        """Helper to check that a URI is defined as the given class"""
        c = self.constants
        rcl = list(c.graph.objects(uri, RDF.type))
        self.assertIn(c.entitylabels.get(ocl, c.predicates.get(ocl)), rcl,
                        f"Class of {uri} should be {ocl}")

    def get_external_id(self, uri):
        """Return the content of the E42 identifier set via an E15 for the given entity."""
        # Find the E15
        c = self.constants
        e15s = [x for x in c.graph.subjects(c.predicates['P140'], uri)
                if c.graph.value(x, RDF.type) == c.entitylabels['E15']]
        self.assertEqual(1, len(e15s), f"There should be one E15 assertion for {uri}")
        # Chain down the E15 to find the identifier value
        e42 = c.graph.value(e15s[0], c.predicates['P37'], any=False)
        self.assertIsNotNone(e42, "Identifier should exist")
        pbwid = c.graph.value(e42, c.predicates['P190'], any=False)
        self.assertIsNotNone(pbwid, "Identifier content should exist")
        return pbwid

    def get_object(self, subj, pred):
        c = self.constants
        if pred == 'label':
            pred_obj = c.entity_label
        else:
            pred_obj = c.predicates[pred]
        try:
            obj = c.graph.value(subj, pred_obj, any=False)
        except UniquenessError:
            self.fail(f"Object of {subj} : {pred} should be unique")
        self.assertIsNotNone(obj, f"Object of {subj} : {pred} should exist")
        return obj


    # Tests begin here
    def setUp(self):
        # Test against the GraphDB instance in config.py
        store = sparqlstore.SPARQLStore(config.graphuri, method='POST', auth=(config.graphuser, config.graphpw))
        # Make / retrieve the global nodes and self.constants
        self.constants = PBWstarConstants.PBWstarConstants(store=store, graph=config.graphname)

        c = self.constants
        # Get the URIs for each of our test people
        for p in self.td_people.keys():
            # Chain through to find the person from the ID
            try:
                e42 = c.graph.value(None, c.predicates['P190'], Literal(p), any=False)
                self.assertIsNotNone(e42)
                e15 = c.graph.value(None, c.predicates['P37'], e42, any=False)
                self.assertIsNotNone(e15)
                puri = c.graph.value(e15, c.predicates['P140'], any=False)
                self.assertIsNotNone(puri)
                self.td_people[p]['uri'] = puri
                # Verify the URI matches the expected deterministic URI
                if 'expected_uri' in self.td_people[p]:
                    self.assertEqual(self.td_people[p]['expected_uri'], puri,
                                   f"Person {p} URI should match expected deterministic URI")
            except UniquenessError:
                self.fail("ID should lead to unique person")

    # TODO add extra assertions for the eunuchs and K62
    def test_gender(self):
        """Test that each person has the gender assignments we expect"""
        c = self.constants
        p_uri_list = '\n'.join([f"{d['uri'].n3()}" for d in self.td_people.values()])
        sparql = f"""
select ?p_uri ?gender where {{
    VALUES ?p_uri {{
        {p_uri_list}
    }}
    ?a1 a {c.get_assertion_for_predicate('P41')} ;
        {c.star_subject} ?ga ;
        {c.star_object} ?p_uri ;
        {c.star_auth} {c.pbw_agent.n3()} .
    ?a2 a {c.get_assertion_for_predicate('P42')} ;
        {c.star_subject} ?ga ;
        {c.star_object} [a {c.get_label('C11')} ; {c.label_n3} ?gender ] ;
        {c.star_auth} {c.pbw_agent.n3()} .
}}"""
        res = c.graph.query(sparql)
        # Save the results for lookup
        genders = defaultdict(list)
        for row in res:
            genders[row['p_uri']].append(row['gender'].toPython())
        # Check that they are correct
        for person, pinfo in self.td_people.items():
            p_uri = pinfo['uri']
            self.assertIsNotNone(genders.get(p_uri))
            self.assertListEqual(genders[p_uri], pinfo.get('gender', []),  # type: ignore[arg-type]
                                 f"Test gender for {person}")

    # The identifier is the name as PBW has it in the original language.
    def test_identifier(self):
        """Test that each person has the main appellation given in the PBW database"""
        c = self.constants
        p_uri_list = '\n'.join([f"{d['uri'].n3()}" for d in self.td_people.values()])
        sparql = f"""
select ?p_uri ?mainid where {{
    VALUES ?p_uri {{
        {p_uri_list}
    }}
    ?a1 a {c.get_assertion_for_predicate('P1')} ;
        {c.star_subject} ?p_uri ;
        {c.star_object} [a {c.get_label('E33A')} ; {c.get_label('P190')} ?mainid ] ;
        {c.star_auth} {c.pbw_agent.n3()} .
}}"""
        res = c.graph.query(sparql)
        # Save the results for lookup
        identifiers = dict()
        for row in res:
            identifiers[row['p_uri']] = row['mainid'].toPython()
        # Check that they are correct
        for person, pinfo in self.td_people.items():
            p_uri = cast(URIRef, pinfo['uri'])
            self.assertIsNotNone(identifiers.get(p_uri), f"Identifier found for {person}")
            self.assertEqual(pinfo.get('identifier', ''), identifiers[p_uri], f"Test identifier for {person}")  # type: ignore[arg-type]
            # Check that the descriptors are correct too
            self.assertEqual(pinfo.get('descriptor', ''), self.get_object(p_uri, 'label').toPython(),  # type: ignore[arg-type]
                             f"Test descriptor for {person}")


    def test_appellation(self):
        """Test that each person has the second or alternative names assigned, as sourced assertions"""
        c = self.constants
        # Prod has wrong data; allow this for the time being
        if config.dbmode == 'prod':
            # noinspection PyTypeChecker
            self.td_people['Konstantinos 64']['altname']['Θεοδώρῳ']['source'] = \
            '“Βυζαντινὰ χρυσόβουλλα καὶ πιττάκια”, Ἐκκλησιαστικὴ Ἀλήθεια 4 (1883-84) 405-406'
        for person, pinfo in self.td_people.items():
            names = dict()
            if 'secondname' in pinfo:
                names.update(pinfo.get('secondname', {}))  # type: ignore[arg-type]
            if 'altname' in pinfo:
                names.update(pinfo.get('altname', {}))  # type: ignore[arg-type]
            if len(names) > 0:
                sparql = f"""
select ?appellation ?src where {{
    ?a1 a {c.get_assertion_for_predicate('P1')} ;
        {c.star_subject} {pinfo['uri'].n3()} ;
        {c.star_object} ?appellation ;
        {c.star_auth} ?authority .
    ?passage {c.star_src} ?a1 .
    OPTIONAL {{
        ?a2 a {c.get_assertion_for_predicate('R15')} ;
            {c.star_subject} [a {c.get_label('F2P')} ; {c.label_n3} ?src ] ;
            {c.star_object} ?passage .
    }}
}}"""
                res = c.graph.query(sparql)
                found_appels = dict()
                for row in res:
                    appel = row['appellation']
                    # The appellation should be an E33_E41, have an English and an original language
                    self.check_class(appel, 'E33A')
                    values = [v for v in c.graph.objects(appel, c.predicates['P190'])]
                    self.assertEqual(2, len(values))
                    langs = {x.language: x.toPython() for x in values}
                    # Fortunately for us all the original language appellations are Greek
                    self.assertTrue('en' in langs)
                    self.assertTrue('grc' in langs)
                    # Add the count and the source text to the found_appels dict. If the name is
                    # already there (i.e. there are multiple assertions) remove the source text.
                    test_name = langs['grc']
                    if test_name in found_appels:
                        found_appels[test_name]['count'] += 1
                        if 'source' in found_appels[test_name]:
                            del found_appels[test_name]['source']
                    else:
                        found_appels[test_name] = {'count': 1, 'source': row['src'].toPython()}
                # Check that we found all of them
                self.assertDictEqual(names, found_appels)

    def test_death(self):
        """Test that each person has at most one death event, since they all only died once. Also
        test that the assertions look correct"""
        c = self.constants

        for person, pinfo in self.td_people.items():
            # Check if the person should have a death event.
            if 'death' not in pinfo:
                continue
            # We already know what URI the death event should be.
            devent = make_uri(str(pinfo['uri']), 'death')
            # See if we have the expected info about the death event in question.
            # Each event should have N description assertions in English, and M date assertions.
            # They should also all be sourced.
            sparql = f"""
SELECT ?desc ?src ?when WHERE {{
    ?da {c.star_subject} {devent.n3()} ;
        {c.star_object} {pinfo['uri'].n3()} ;
        a {c.get_assertion_for_predicate('P100')} .
    ?a1 {c.star_object} {devent.n3()} ;
        a {c.get_assertion_for_predicate('P67')} ;
        ^{c.star_src} ?src ;
        {c.star_subject} [a {c.get_label('E33')}; {c.get_label('P190')} ?desc] .
    FILTER(LANGMATCHES(LANG(?desc), 'en'))
    OPTIONAL {{
        ?a2 {c.star_subject} {devent.n3()} ;
            a {c.get_assertion_for_predicate('P4')} ;
            {c.star_based} ?src ;
            {c.star_object} [a {c.get_label('E52')}; {c.get_label('P79')} ?when; {c.get_label('P80')} ?when] .
    }}
}}"""
            res = c.graph.query(sparql)
            descs = set()
            srces = set()
            dates = set()
            for row in res:
                if row['desc']:
                    descs.add(row['desc'].toPython())
                if row['src']:
                    srces.add(row['src'].toPython())
                if row['when']:
                    dates.add(row['when'].toPython())
            self.assertEqual(pinfo['death']['count'], len(descs), "Death description count for %s" % person)
            self.assertEqual(pinfo['death']['count'], len(srces), "Death source count for %s" % person)
            self.assertEqual(pinfo['death']['dated'], len(dates), "Death date count for %s" % person)

    def test_ethnicity(self):
        """Test that the ethnicity was created correctly for our people with listed ethnicities"""
        c = self.constants
        for person, pinfo in self.td_people.items():
            # Find those with a declared ethnicity. This means a membership in a group of the given type.
            if 'ethnicity' in pinfo:
                eths = pinfo['ethnicity']
                sparql = f"""
select ?eth (count(?eth) as ?act) where {{
    ?a a {c.get_assertion_for_predicate('P107')} ;
        {c.star_subject} [a {c.get_label('E74E')} ; {c.label_n3} ?eth ] ;
        {c.star_object} {pinfo['uri'].n3()} .
}} group by ?eth"""
                res = c.graph.query(sparql)
                rowct = 0
                for row in res:
                    rowct += 1
                    ethlabel = row['eth'].toPython()
                    self.assertTrue(ethlabel in eths.keys())
                    self.assertEqual(eths[ethlabel], row['act'].toPython())
                self.assertEqual(len(eths.keys()), rowct, "Ethnicity count for %s" % person)

    def test_religion(self):
        """Test that our one religious affiliation was created correctly"""
        c = self.constants
        for person, pinfo in self.td_people.items():
            # Check that the religious assertions were created, and that they have the correct authority.
            if 'religion' in pinfo:
                rels = pinfo['religion']
                sparql = f"""
select ?rel ?auth where {{
    ?a a {c.get_assertion_for_predicate('SP36')} ;
        {c.star_subject} ?relaff ;
        {c.star_object} {pinfo['uri'].n3()} ;
        {c.star_auth} ?auth .
    ?a2 a {c.get_assertion_for_predicate('SP35')} ;
        {c.star_subject} ?relaff ;
        {c.star_object} [a {c.get_label('C24')} ; {c.label_n3} ?rel ] ;
        {c.star_auth} ?auth .
}}"""
                res = c.graph.query(sparql)
                # We are cheating by knowing that no test person has more than one religion specified
                rows = [x for x in res]
                self.assertEqual(1, len(rows))
                found_rel = rows[0]['rel'].toPython()
                self.assertTrue(found_rel in rels.keys())
                authority = self.get_external_id(rows[0]['auth']).toPython()
                self.assertIn(authority, rels[found_rel])

    def test_occupation(self):
        """Test that social roles / non-legal designations (formerly "occupations") are set correctly"""
        c = self.constants
        for person, pinfo in self.td_people.items():
            # Check that the occupation assertions were created
            if 'occupation' in pinfo:
                sparql = f"""
select ?occ where {{
    ?a a {c.get_assertion_for_predicate('SP13')} ;
        {c.star_subject} ?pocc ;
        {c.star_object} {pinfo['uri'].n3()} .
    ?a2 a {c.get_assertion_for_predicate('SP14')} ;
        {c.star_subject} ?pocc ;
        {c.star_object} [a {c.get_label('C2')} ; {c.label_n3} ?occ ] .
    ?pocc a {c.get_label('C1')} .
}}"""
                res = c.graph.query(sparql)
                ctr = Counter([row['occ'].toPython() for row in res])
                self.assertDictEqual(pinfo.get('occupation', {}), ctr, "Test social roles for %s" % person)  # type: ignore[arg-type]

    def test_legalrole(self):
        """Test that legal designations are set correctly"""
        c = self.constants
        # Override some of the values if we are testing prod (see comments in people hash).
        if config.dbmode == 'prod':
            self.td_people['Gagik 101']['legalrole']['Archon'] = 2  # type: ignore[index,call-overload]
            self.td_people['Ioannes 102']['legalrole']['Metropolitan'] = 13  # type: ignore[index,call-overload]
        for person, pinfo in self.td_people.items():
            # Check that the occupation assertions were created
            if 'legalrole' in pinfo:
                sparql = f"""
select ?role where {{
    ?a a {c.get_assertion_for_predicate('SP26')} ;
        {c.star_subject} ?prole ;
        {c.star_object} {pinfo['uri'].n3()} .
    ?a2 a {c.get_assertion_for_predicate('SP33')} ;
        {c.star_subject} ?prole ;
        {c.star_object} [a {c.get_label('C12')} ; {c.label_n3} ?role ] .
    ?prole a {c.get_label('C13')} .
}}"""
                res = c.graph.query(sparql)
                ctr = Counter([row['role'].toPython() for row in res])
                self.assertDictEqual(pinfo.get('legalrole', {}), ctr, "Test legal roles for %s" % person)  # type: ignore[arg-type]

    def test_locations(self):
        """Check location assertions."""
        c = self.constants
        for person, pinfo in self.td_people.items():
            if 'location' in pinfo:
                sparql = f"""
select ?locid ?locuri ?locidval where {{
    ?a1 {c.star_object} {pinfo['uri'].n3()} ;
        a {c.get_assertion_for_predicate('P11')} ;
        {c.star_subject} ?locevent ;
        {c.star_auth} ?locauth .
    ?a2 {c.star_subject} ?locevent ;
        a {c.get_assertion_for_predicate('P7')} ;
        {c.star_object} ?loc ;
        {c.star_auth} ?locauth .
    ?locsrc {c.star_src} ?a1, ?a2 .
    ?loc {c.label_n3} ?locid .
    ?locis {c.star_subject} ?loc ;
           a {c.get_assertion_for_predicate('ID8')} ;
           {c.star_object} ?locuri .
    ?loc_e15 {c.star_subject} ?loc ;
             {c.star_auth} {c.pbw_agent.n3()} ;
             {c.get_label('P37')} [a {c.get_label('E42')}; {c.get_label('P190')} ?locidval] .
}}"""
                res = c.graph.query(sparql)
                ctr = Counter([f"{row['locid'].toPython()}|{row['locuri']}" for row in res])
                self.assertDictEqual(pinfo.get('location', {}), ctr, "Test location assertions for %s" % person)  # type: ignore[arg-type]
                for row in res:
                    self.assertTrue(isinstance(row['locidval'].toPython(), str))
                    # We only need to test one
                    break

    def test_languageskill(self):
        """Test that our Georgian monk has his language skill set correctly"""
        c = self.constants
        for person, pinfo in self.td_people.items():
            # Find those with a language skill set
            if 'language' in pinfo:
                sparql = f"""
select ?kh where {{
    ?a a {c.get_assertion_for_predicate('SP38')} ;
        {c.star_subject} {pinfo['uri'].n3()} ;
        {c.star_object} ?lskill .
    ?a2 a {c.get_assertion_for_predicate('SP37')} ;
        {c.star_subject} ?lskill ;
        {c.star_object} [ a {c.get_label('C29')} ; {c.label_n3} ?kh ] .
    ?lskill a {c.get_label('C21')} .
}}"""
                res = c.graph.query(sparql)
                rows = list(res)
                # At the moment we do only have one
                self.assertEqual(1, len(rows))
                self.assertEqual(pinfo['language'], rows[0]['kh'].toPython(), "Test language for %s" % person)

    def test_kinship(self):
        """Test the kinship assertions for one of our well-connected people"""
        c = self.constants
        for person, pinfo in self.td_people.items():
            if 'kinship' in pinfo:
                sparql = f"""
select distinct ?kin ?kintype where {{
    ?a {c.star_object} {pinfo['uri'].n3()} ;
        a {c.get_assertion_for_predicate('SP17')};
        {c.star_subject} ?kg .
    ?a2 {c.star_subject} ?kg ;
        a {c.get_assertion_for_predicate('SP18')} ;
        {c.star_object} ?kin .
    ?a3 {c.star_subject} ?kg  ;
        a {c.get_assertion_for_predicate('SP16')} ;
        {c.star_object} [ a {c.get_label('C4')} ; {c.label_n3} ?kintype ] .
    ?kg a {c.get_label('C3')} .
}}"""
                res = c.graph.query(sparql)
                foundkin = defaultdict(list)
                for row in res:
                    k = row['kintype'].toPython()
                    foundkin[k].append(self.get_external_id(row['kin']).toPython())
                for k in foundkin:
                    foundkin[k] = sorted(foundkin[k])
                self.assertDictEqual(pinfo.get('kinship', {}), foundkin, "Kinship links for %s" % person)  # type: ignore[arg-type]

    def test_possession(self):
        """Check possession assertions. Test the sources and authors/authorities while we are at it."""
        c = self.constants
        for person, pinfo in self.td_people.items():
            # Find those who possess something. All the possessions are documented in written sources
            # whose authors are also in PBW; exploit this to test that the written sources were set up correctly.
            if 'possession' in pinfo:
                # a: person is object property of possession
                # idass: according to author, who is known by an identifier
                # a2: as we know from source extract, which belongs to the edition
                # a3: the edition belongs to a text
                # a4: the text belongs to a creation event
                # a5: the creation involves our author, who carried it out.
                sparql = f"""
select ?poss ?authorid ?src ?srctext where {{
    ?a a {c.get_assertion_for_predicate('P51')} ;
        {c.star_subject} [a {c.get_label('E18')} ; {c.label_n3} ?poss ] ;
        {c.star_object} {pinfo['uri'].n3()} ;
        {c.star_auth} ?author ;
        ^{c.star_src} ?srcuri .
    ?idass a {c.get_label('E15')} ;
        {c.star_subject} ?author ;
        {c.get_label('P37')} [ a {c.get_label('E42')} ; {c.get_label('P190')} ?authorid ] ;
        {c.star_auth} {c.pbw_agent.n3()} .
    ?a2 a {c.get_assertion_for_predicate('R15')} ;
        {c.star_subject} ?edition ;
        {c.star_object} ?srcuri .
    ?a3 a {c.get_assertion_for_predicate('R76')} ;
        {c.star_subject} ?edition ;
        {c.star_object} ?text .
    ?a4 a {c.get_assertion_for_predicate('R17')} ;
        {c.star_subject} ?creation ;
        {c.star_object} ?text .
    ?a5 a {c.get_assertion_for_predicate('P14')} ;
        {c.star_subject} ?creation ;
        {c.star_object} ?author .
    ?srcuri a {c.get_label('E33')} ;
        {c.label_n3} ?src ;
        {c.get_label('P190')} ?srctext .
}}"""
                res = c.graph.query(sparql)
                rowct = 0
                for row in res:
                    rowct += 1
                    poss = row['poss'].toPython()
                    author = row['authorid'].toPython()
                    src = row['src'].toPython()
                    srctext = row['srctext'].toPython()
                    self.assertTrue(poss in pinfo['possession'],
                                    "Test possession is correct for %s" % person)
                    (agent, reference, quote) = pinfo['possession'][poss]
                    self.assertEqual(agent, author, "Test possession authority is set for %s" % person)
                    self.assertEqual(reference, src, "Test possession source ref is set for %s" % person)
                    self.assertEqual(quote, srctext, "Test possession content is set for %s" % person)
                self.assertEqual(rowct, len(pinfo['possession'].keys()),
                                 "Test %s has the right number of possessions" % person)

    def test_uncertain_ident(self):
        """Check that the uncertain identifications were set up correctly, and that
        none of the Anonymi/Anonymae made it in."""
        c = self.constants
        for person, pinfo in self.td_people.items():
            if 'maybe' in pinfo:
                sparql = f"""
SELECT ?alternate WHERE {{
    ?a1 {c.star_subject} {pinfo['uri'].n3()} ;
        a {c.get_assertion_for_predicate('ID8')}, {c.get_label('S5')} ;
        {c.star_object} [a {c.get_label('E21')} ; {c.label_n3} ?alternate] ;
        {c.star_auth} {c.pbw_agent.n3()} .
}}"""
                res = c.graph.query(sparql)
                if pinfo['maybe'] == ['']:
                    # There should be zero results.
                    self.assertEqual(0, count_result(res), "Test that %s has no uncertain identities" % person)
                else:
                    self.assertCountEqual(pinfo['maybe'], [row['alternate'].toPython() for row in res],
                                         "Test that %s has the right uncertain identities" % person)

    def test_boulloterions(self):
        """For each boulloterion, check that it exists only once and has only one inscription."""
        c = self.constants
        found = set()
        boulloterions_to_test = '\n'.join([Literal(str(x)).n3() for x in self.td_boulloterions.keys()])
        sparql = f"""
SELECT ?boul ?inscr ?src ?auth WHERE {{
    VALUES ?boulid {{
        {boulloterions_to_test}
    }}
    ?ida {c.get_label('P37')} [ a {c.get_label('E42')} ; {c.get_label('P190')} ?boulid ] ;
        {c.star_subject} ?boul ;
        a {c.get_label('E15')} .
    ?a {c.star_subject} ?boul ;
        a {c.get_assertion_for_predicate('P128')} ;
        {c.star_object} ?inscr ;
        {c.star_auth} ?auth ;
        {c.star_based} ?src .
}}"""
        res = c.graph.query(sparql)
        for row in res:
            # Check the types
            self.check_class(row['boul'], 'E22B')
            self.check_class(row['inscr'], 'E34')

            # Its identity should be a PBW URL with some boulloterion ID
            boulid = int(self.get_external_id(row['boul']))
            # We should be expecting this boulloterion
            self.assertIn(boulid, self.td_boulloterions, "Boulloterion %d should exist" % boulid)
            boulinfo = self.td_boulloterions[boulid]

            # but we should not have seen it yet
            self.assertNotIn(boulid, found, "Boulloterion %d should not be duplicated" % boulid)
            found.add(boulid)
            # The boulloterion should have its title
            descname = self.get_object(row['boul'], 'label')
            self.assertEqual(Literal(boulinfo['identifier']), descname)
            # The boulloterion should have a correct inscription (we only record the Greek)
            inscr = [v for v in c.graph.objects(row['inscr'], c.predicates['P190'])]
            self.assertEqual(1, len(inscr))
            self.assertEqual(Literal(boulinfo['inscription'], lang='grc'), inscr[0],
                             f"boulloterion {boulid} inscription should match")

            # The boulloterion should have the correct named authority or authorities
            auth = self.get_object(row['auth'], 'label')
            # Alphabetize the authority string we got. This also de-Literals it.
            alph_auth = '; '.join(sorted(auth.split('; ')))
            real_auth = boulinfo.get('auth', 'Jeffreys, Michael J.')
            self.assertEqual(real_auth, alph_auth, f"Authority for boulloterion {boulid} correctly set")
            # Separate query to check the boulloterion sources on the inscription assertion
            if len(boulinfo['sources']) > 1:
                # Source should be a Bibliography which contains a set of texts
                self.check_class(row['src'], 'E73B')
                # Get the texts of this bibliography
                sources = c.graph.objects(row['src'], c.predicates['P165'])
            else:
                # Source should be a single text
                self.check_class(row['src'], 'F2P')
                sources = [row['src']]
            for source in sources:
                # There should be an identifier on the source with the PBW short name
                src_e15 = c.graph.value(None, c.predicates['P140'], source)
                self.assertIsNotNone(src_e15, "Source %s should have an ID assignment" % source)
                src_e42 = c.graph.value(src_e15, c.predicates['P37'], None)
                self.assertIsNotNone(src_e42, "Source %s should have an ID" % source)
                skey = str(self.get_object(src_e42, 'P190'))
                self.assertIn(skey, boulinfo['sources'].keys(),
                              f"Source {skey} should be there for boulloterion {boulid}")
                src_bib = str(self.get_object(source, 'label'))
                self.assertEqual(boulinfo['sources'][skey], src_bib,f"Source {skey} has the wrong bib string")

            # Separate query to check the boulloterion seals and their respective assertions. A seal was
            # produced by a boulloterion and belongs to a collection according to the same authority as above,
            # and these assertions have no explicit source.
            sealq = f"""
select ?seal ?coll where {{
    ?sealass {c.star_subject} {row['boul'].n3()} ;
        a {c.get_assertion_for_predicate('L1')} ;
        {c.star_object} ?seal ;
        {c.star_auth} ?auth .
    ?collass {c.star_object} ?seal ;
        {c.star_subject} ?coll;
        a {c.get_assertion_for_predicate('P46')} ;
        {c.star_auth} ?auth .
}}"""
            r3 = c.graph.query(sealq)
            sealcolls = dict()
            for row3 in r3:
                # Get the seal dict value and check its type
                self.check_class(row3['seal'], 'E22S')
                sealid = self.get_object(row3['seal'], 'label')
                # Check that the seal hasn't been seen yet. TODO can't do this until seal IDs are unique
                # self.assertIsNone(sealcolls.get(sealid))
                # Add the seal and its collection
                collid = self.get_object(row3['coll'], 'label')
                sealcolls[sealid] = collid
            # Check that we found all the seals
            expected_colls = {Literal(k): Literal(v) for k, v in boulinfo['seals'].items()}
            self.assertDictEqual(expected_colls, sealcolls)

    def test_text_sources(self):
        """Spot-check different textual sources and make sure they are set up correctly"""
        c = self.constants
        # Remove the source that is wrong in prod
        if config.dbmode == 'prod':
            del self.spot_sources['kleinchroniken_5']
        for s, sinfo in self.spot_sources.items():
            if 'author' in sinfo:
                # The Chronographia: text was created by author according to author based on passage
                # The typikon: text was created by author according to editor
                # The praktikon: text was created by author according to PBW editor
                # Yahya: text was created by author according to editor based on *edition*
                # All: text has edition according to editor based on edition
                # All: edition was created by editor according to PBW reader
                sparql = f"""
select ?text ?author ?authority ?editor ?edition ?pbwed ?passage where {{
    ?text a {c.get_label('F2T')} ;
        {c.label_n3} {Literal(sinfo.get('text')).n3()} .
    ?tc1 a {c.get_assertion_for_predicate('R17')} ;
        {c.star_subject} ?tc ;
        {c.star_object} ?text ;
        {c.star_auth} ?authority ;
        ^{c.star_src} ?passage .
    ?tc2 a {c.get_assertion_for_predicate('P14')} ;
        {c.star_subject} ?tc ;
        {c.star_object} ?author ;
        {c.star_auth} ?authority ;
        ^{c.star_src} ?passage .
    ?ted a {c.get_assertion_for_predicate('R76')} ;
        {c.star_subject} ?edition ;
        {c.star_object} ?text ;
        {c.star_auth} ?editor ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
    ?ec1 a {c.get_assertion_for_predicate('R17')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?edition ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
    ?ec2 a {c.get_assertion_for_predicate('P14')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?editor ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
}}"""
            elif 'text' in sinfo:
                # The 1094 synod: text has edition according to PBW editor based on title page
                sparql = f"""
select ?text ?editor ?edition ?pbwed where {{
    ?text a {c.get_label('F2T')} ;
        {c.label_n3} {Literal(sinfo.get('text')).n3()} .
    ?ted a {c.get_assertion_for_predicate('R76')} ;
        {c.star_subject} ?edition ;
        {c.star_object} ?text ;
        {c.star_auth} ?editor ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ].
    ?ec1 a {c.get_assertion_for_predicate('R17')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?edition ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
    ?ec2 a {c.get_assertion_for_predicate('P14')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?editor ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
}}"""
            else:
                # The Christos Philanthropos doc: edition was created by editors according to editors based on edition.
                # We have to match the group of editors. Also, we never saved the identifier key in the DB.
                sparql = f"""
select ?editor ?edition ?pbwed where {{
    ?edition a {c.get_label('F2P')} ;
        {c.label_n3} {Literal(sinfo.get('edition')).n3()} .
    ?ec1 a {c.get_assertion_for_predicate('R17')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?edition ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
    ?ec2 a {c.get_assertion_for_predicate('P14')} ;
        {c.star_subject} ?ec ;
        {c.star_object} ?editor ;
        {c.star_auth} ?pbwed ;
        ^{c.star_src} [ a {c.get_label('E33')} ; {c.label_n3} "title page" ] .
}}
"""
            result = [row for row in c.graph.query(sparql)]
            # Check that there is one result
            self.assertEqual(1, len(result))
            # Check the types of the various entities if we know them unambiguously
            data = result[0]
            self.check_class(data['edition'], 'F2P')
            # Check that the passages in support of authorship are set up correctly
            if 'passage' in data.asdict():
                self.check_class(data['passage'], 'E33')
                found_struct = {'label': self.get_object(data['passage'], 'label')}
                apassage = sinfo.get('apassage', {})
                if 'P190' in apassage:
                    found_struct['P190'] = self.get_object(data['passage'], 'P190')
                self.assertDictEqual(apassage, found_struct)  # type: ignore[arg-type]
            if 'tc' in data.asdict():
                self.check_class(data['tc'], 'F28')
            if 'text' in data.asdict():
                self.check_class(data['text'], 'F2T')
                self.assertEqual(Literal(sinfo.get('text')), self.get_object(data['text'], 'label'))
            else:
                self.assertIsNone(data.get('text'), f"Text should not be present for {s}")
            # Check that the information corresponds to what we expect
            if 'author' in sinfo:
                self.check_class(data['author'], 'E21')
                self.assertEqual(Literal(sinfo.get('author')), self.get_object(data['author'], 'label'))
            if 'authority' in sinfo:
                self.assertEqual(Literal(sinfo.get('authority')), self.get_object(data['authority'], 'label'))
            self.assertEqual(Literal(sinfo.get('edition')), self.get_object(data['edition'], 'label'))
            self.assertEqual(Literal(sinfo.get('editor')), self.get_object(data['editor'], 'label'))

            # Now check that the passages are present & correct and have the right authority
            spq = f"""
select ?pbwed (count(?passage) as ?pct) where {{ 
    ?psa a {c.get_assertion_for_predicate('R15')} ;
        {c.star_subject} {data['edition'].n3()} ;
        {c.star_object} ?passage ;
        {c.star_auth} ?pbwed .
}} group by ?pbwed"""
            passages = c.graph.query(spq)
            # There should only be one PBW editor / editor group per edition
            self.assertEqual(1, len(passages))
            for row in passages:
                pbwed = self.get_object(row['pbwed'], 'label')
                self.assertEqual(Literal(sinfo.get('pbwed')), pbwed)
                # When we test against production we can't guarantee an exact number, but there should be
                # at least the number from the test database.
                self.assertGreaterEqual(row['pct'].toPython(), sinfo.get('passages'))

    def test_text_composites(self):
        """Check that the PBW composite sources in the test data were set up correctly."""
        c = self.constants
        for ckey, cinfo in self.source_composites.items():
            # Check that the composite source exists and is connected to only its components.
            sparql = f"""
    select ?things where {{
        ?c a {c.get_label('F2P')} ;
           {c.label_n3} {Literal(cinfo['citation']).n3()} .
        ?cid a {c.get_label('E15')} ;
             {c.star_subject} ?c ;
             {c.star_auth} {c.pbw_agent.n3()} ;
             {c.get_label('P37')} [ a {c.get_label('E42')} ; {c.get_label('P190')} {Literal(ckey).n3()} ] .
        ?link a {c.get_assertion_for_predicate('R5')} ;
              {c.star_subject} ?c ;
              {c.star_object} ?part ;
              {c.star_auth} {c.r11_agent.n3()} ;
              {c.star_based} ?c .
        ?partid a {c.get_label('E15')} ;
                {c.star_subject} ?part ;
                {c.star_auth} {c.r11_agent.n3()} ;
                {c.get_label('P37')} [ a {c.get_label('E42')} ; {c.get_label('P190')} ?things ] .
    }}
"""
            composite_links = [row for row in c.graph.query(sparql)]
            self.assertEqual(len(cinfo['components']), len(composite_links))
            for row in composite_links:
                self.assertIn(row['things'].toPython(), cinfo['components'])


    def test_readings(self):
        """Check that the CRMinf structures for interpretative readings are set up correctly."""
        c = self.constants
        # First make sure that the assertion types without interpretative reading shouldn't have them
        exempt = [c.get_assertion_for_predicate(x) for x in ('P41', 'P42',  # gender, no explicit editor
                                                             'P1',  # identifier, no explicit editor
                                                             'R5',  # links to composite sources
                                                             'L1', 'P46', 'P128',  # setting up boulloteria
                                                             'P14', 'R15', 'R17', 'R76',  # setting up text  metadata
                                                             'ID7',  # mapping to external ID, no explicit source
                                                             'ID8'  # uncertain ident, no explicit editor
                                                            )]
        exempt.extend((c.get_label('E15'), c.get_label('S5'))) # S5 for the suggestions, E15 for DB identifiers
        sparql = f"""
select distinct ?type where {{
        ?a a ?type ; {c.star_subject} ?sth .
        MINUS {{
            ?propset {c.get_label('J28')} ?a .
        }}
}}
"""
        res = c.graph.query(sparql)
        for row in res:
            self.assertIn(row['type'].n3(c.graph.namespace_manager), exempt,
                          "unread assertion type %s in types exempt from reading" % row['type'])

        # Any assertion that originated from one of our sample sources should have an interpretative reading
        # structure where the interpretation was carried out by the respective PBW editor
        for s, sinfo in self.spot_sources.items():
            # The text is linked to its passages via R15; the passages are linked to assertions via P67;
            # the assertions should belong to some I4 which belongs to an I13 which belongs to an I16
            # which was P14 carried out by the PBW editor.
            reader = sinfo['pbwed']
            sparql = f"""
SELECT DISTINCT ?reader WHERE {{
    ?srcass {c.star_subject} [a {c.get_label('F2P')} ; {c.label_n3} {Literal(sinfo['edition']).n3()}] ;
            {c.star_object} ?passage .
    ?passage {c.star_src} ?assertion .
    ?propset {c.get_label('J28')} ?assertion ;
             a {c.get_label('I4')} .
    ?reading a {c.get_label('I16')} ;
             {c.get_label('P14')} [{c.label_n3} ?reader] ;
             {c.get_label('J23')} [a {c.get_label('I13')} ; {c.get_label('J4')} ?propset ] .
}}"""
            res = c.graph.query(sparql)
            for row in res:
                self.assertEqual(reader, row['reader'].toPython(),
                                 f"Correct PBW editor read source {sinfo['textid']}")

    def test_viewpoints(self):
        """Our authored spot texts should each have a viewpoint attributed to that author with all the
        assertions from that text. Un-authored sources should not."""
        c = self.constants
        for s, sinfo in self.spot_sources.items():
            if 'author' not in sinfo:
                # There should be no I2 Belief connected with the assertions arising from this text.
                sparql = f"""
SELECT DISTINCT ?belief WHERE {{
    ?srcass {c.star_subject} [a {c.get_label('F2P')} ; {c.label_n3} {Literal(sinfo['edition']).n3()}] ;
            {c.star_object} ?passage .
    ?passage {c.star_src} ?assertion .
    ?propset {c.get_label('J28')} ?assertion ;
             a {c.get_label('I4')} .
    ?belief a {c.get_label('I2')} ;
            {c.get_label('J4')} ?propset .
}}"""
                res = c.graph.query(sparql)
                self.assertEqual(0, len(res), f"No I2 Belief should be connected with assertions from {sinfo['textid']}")
            else:
                # There should be a single viewpoint attributed to that author with that text as a source.

                sparql = f"""
 SELECT DISTINCT ?vp ?belief ?propset WHERE {{
     ?vp a {c.get_label('I1')} ;
         {c.get_label('P14')} [{c.label_n3} {Literal(sinfo['author']).n3()}] ;
         ^{c.star_src} [{c.label_n3} {Literal(sinfo['edition']).n3()}] ;
         {c.get_label('J2')} ?belief .
     ?belief a {c.get_label('I2')} ;
             {c.get_label('J4')} ?propset ;
             {c.get_label('J5')} true .
}}"""
                res = c.graph.query(sparql)
                self.assertEqual(1, len(res), f"One viewpoint for {sinfo['textid']} by {sinfo['author']}")
                # Pull out the URI for this viewpoint
                author_vp_propset = list(res)[0]['propset']
                # Collect all assertions arising from this text, apart from the assertion about the creation of the text itself
                sparql = f"""
SELECT DISTINCT ?assertion WHERE {{
    ?srcass {c.star_subject} [a {c.get_label('F2P')} ; {c.label_n3} {Literal(sinfo['edition']).n3()}] ;
            {c.star_object} [{c.star_src} ?assertion] .
    ?assertion {c.star_auth} [{c.label_n3} {Literal(sinfo['author']).n3()}] .
}}
"""
                res = c.graph.query(sparql)
                assertions_from_source = {x['assertion'] for x in res}
                self.assertNotEqual(0, len(assertions_from_source), "Some assertions came from this source")
                # Collect all assertions in a viewpoint sourced from this text
                assertions_in_propset = set(c.graph.objects(author_vp_propset, c.predicates['J28']))
                self.assertSetEqual(assertions_from_source, assertions_in_propset, f"Assertion difference for {sinfo['textid']} by {sinfo['author']}")

    def test_db_entry(self):
        """All the assertions in the database should be attached to DB records, linked to the single entry
        that created them."""
        if config.dbmode == 'prod':
            self.skipTest("skipping DB entry test for production")

        c = self.constants
        # How many assertions do we have? These are the things that have P140 subjects
        total_assertions = len([x for x in c.graph.subjects(c.predicates['P140'])])
        # No assertion should have more than one P140
        total_unique = len([x for x in c.graph.subjects(c.predicates['P140'], unique=True)])
        self.assertEqual(total_assertions, total_unique)

        # Find the assertions that are connected to a database record. There should in theory only
        # be one record.
        sparql = f"""
select (count(?a) as ?numass) ?record ?tstamp ?me ?software where {{
    ?a {c.star_subject} ?somesubj .
    ?record a {c.get_label('D10')} ;
        {c.get_label('L11')} ?a ;
        {c.get_label('P14')} ?me ;
        {c.get_label('P4')} ?tstamp ;
        {c.get_label('L23')} ?software .
    ?software {c.label_n3} "RELEVEN import script for PBW data" .
}} group by ?record ?tstamp ?me ?software"""
        linked = list(c.graph.query(sparql))
        self.assertEqual(1, len(linked))
        result = linked[0]

        self.assertEqual(result['numass'].toPython(), total_assertions)
        self.assertIsNotNone(result['tstamp'])
        self.assertEqual(Literal('Andrews, Tara Lee'), self.get_object(result['me'], 'label'))
        self.assertRegex(str(result['software']),
                             r"https://github.com/erc-releven/PBWgraph/blob/\w+/RELEVEN/graphimportSTAR.py")

        # Now find the readings that are connected to the same database record. They all should be.
        readings = list(c.graph.subjects(RDF.type, c.entitylabels['I16']))
        self.assertGreater(len(readings), 0)
        record = result['record'].n3()
        sparql = f"""
select (count(?r) as ?numrdg) where {{
    ?r a {c.get_label('I16')}.
    {record} {c.get_label('L11')} ?r.
}}
"""
        r2 = list(c.graph.query(sparql))[0]
        self.assertEqual(len(readings), r2['numrdg'].toPython())

    def test_uri_determinism(self):
        """Test that URIs follow the deterministic hashing policy.

        According to RELEVEN/uri_policy.md:
        - Persons: hash("Identifier / Service") where Service = https://pbw2016.kdl.kcl.ac.uk/
        - Types (E55): hash("Type class URI / Term value")
        - Deaths (E69): hash("Person URI / Death")
        - Boulloterions (E22B): hash("Type class URI / Identifier / Service") where Service = https://pbw2016.kdl.kcl.ac.uk/
        - Locations (E27): hash("Reference name / Authority")
        - Passages (E33): hash("Publication URI / Reference [/ Text]")
        """
        c = self.constants

        # Test Person URIs - already verified in setUp
        # Just ensure all people have expected URIs defined
        for person, pinfo in self.td_people.items():
            self.assertIn('expected_uri', pinfo, f"Person {person} should have expected_uri defined")
            self.assertEqual(pinfo['expected_uri'], pinfo['uri'],
                           f"Person {person} URI should be deterministic")

        # Test Gender Type URIs (E55_Type for gender)
        gender_types = {'Male': 'male', 'Female': 'female', 'Eunuch': 'eunuch'}
        for display_name, term_value in gender_types.items():
            expected_gender_uri = make_uri(c.entitylabels['C11'], term_value)
            # Find this type in the graph
            sparql = f"""
SELECT ?type WHERE {{
    ?type a {c.get_label('C11')} ;
          {c.entity_label.n3()} "{display_name}"@en .
}}"""
            res = list(c.graph.query(sparql))
            if res:
                actual_gender_uri = res[0]['type']
                self.assertEqual(expected_gender_uri, actual_gender_uri,
                               f"Gender type '{display_name}' URI should be deterministic")
            else:
                self.fail("There should be gender types in the data")

        # Test death event URIs
        for person, pinfo in self.td_people.items():
            person_uri = pinfo['uri']  # type: ignore[misc]
            death_info = pinfo.get('death', {})
            if 'death' in pinfo and death_info.get('count', 0) > 0:  # type: ignore[union-attr]
                # Check that death URI is hash(person_uri / death)
                expected_death_uri = make_uri(str(person_uri), 'death')
                sparql = f"""
SELECT ?death WHERE {{
    ?death_ass a {c.get_assertion_for_predicate('P100')} ; 
        {c.star_subject} ?death ;
        {c.star_object} {person_uri.n3()} .
}}"""
                res = list(c.graph.query(sparql))
                self.assertEqual(1, len(res), f"Person {person} should have a death event")
                for row in res:
                    actual_death_uri = row['death']
                    self.assertEqual(expected_death_uri, actual_death_uri,
                                   f"Death event for {person} should have deterministic URI")

        # Test boulloterion URIs
        expected_boul_uris = dict()
        for boulloterion, binfo in self.td_boulloterions.items():
            expected_boul_uris[str(boulloterion)] = make_uri(
                c.entitylabels['E22B'], boulloterion, c.pbw_agent)
        sparql = f"""
SELECT ?identifier ?boul WHERE {{
        ?e15 a {c.get_label('E15')} ;
        {c.star_subject} ?boul ;
        {c.get_label('P37')} [{c.get_label('P190')} ?identifier] .
    ?boul a {c.get_label('E22B')} .
}}
"""
        res = c.graph.query(sparql)
        self.assertLess(0, len(res), f"We should have boulloteria from the query")
        for row in res:
            self.assertEqual(expected_boul_uris[str(row['identifier'])], row['boul'],
                             f"Boulloterion URI for {row['identifier']} should be deterministic")

        # Test passage URIs from possession factoids
        for person, pinfo in self.td_people.items():
            if 'possession' not in pinfo:
                continue
            # Lookup the sources on the possession factoids and their associated publications
            for poss, possinfo in pinfo['possession'].items():
                sparql = f"""
select ?srcuri ?edition where {{
    ?a a {c.get_assertion_for_predicate('P51')} ;
        {c.star_subject} [a {c.get_label('E18')} ; {c.label_n3} {Literal(poss).n3()} ] ;
        {c.star_object} {pinfo['uri'].n3()} ;
        {c.star_auth} ?author ;
        ^{c.star_src} ?srcuri .
    ?a2 a {c.get_assertion_for_predicate('R15')} ;
        {c.star_subject} ?edition ;
        {c.star_object} ?srcuri .
    ?srcuri a {c.get_label('E33')} ;
        {c.label_n3} {Literal(possinfo[1]).n3()} .
}}"""
                res = list(c.graph.query(sparql))
                self.assertEqual(1, len(res), f"We should have a single passage from the query")
                for row in res:
                    expected_passage_uri = make_uri(str(row['edition']), possinfo[1], possinfo[2])
                    self.assertEqual(expected_passage_uri, row['srcuri'],
                                     f"URI for passage {possinfo[1]} should be deterministic")

    @unittest.skip("for now")
    def test_repeat(self):
        """If we have a DB connection and re-run the import, there should be zero new assertions
        and the graph should not change."""
        if config.dbmode == 'prod':
            self.skipTest("skipping data regeneration test for production")

        # See how many triples are in the graph
        c = self.constants
        graph_size = len(c.graph)
        # Write out the graph as is
        with NamedTemporaryFile(delete=False) as tf:
            tf_name = tf.name
            c.graph.serialize(tf)
        # Regenerate the graph. If we don't have a database connection, we end the test.
        gimport = graphimportSTAR.graphimportSTAR(origgraph=tf_name, testmode=True)
        try:
            gimport.process_persons()
        except DatabaseError:
            self.skipTest("Cannot run data regeneration test without a MySQL connection.")
        # Check the length of the resulting graph
        self.assertEqual(graph_size, len(gimport.g), "Regeneration of graph results in no change to size of graph")
        # Check that the triples are all identical
        for triple in c.graph:
            self.assertTrue(triple in gimport.g, f"Triple {triple} exists in both graphs")


if __name__ == '__main__':
    unittest.main()
