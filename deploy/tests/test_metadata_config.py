import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, unquote, urlsplit

PACKAGE = Path(__file__).resolve().parents[1] / 'package'
sys.path.insert(0, str(PACKAGE))
import manage


class MetadataConfigTest(unittest.TestCase):
    def launch_config(self, **settings):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'tibridge.conf'
            lines = (PACKAGE / path.name).read_text().splitlines()
            for key, value in settings.items():
                lines = [line for line in lines if not line.startswith(key + '=')]
                lines.append(key + '=' + value)
            path.write_text('\n'.join(lines), encoding='utf-8')
            with patch('os.execve') as execute:
                manage.launch(manage.config(path))
            return execute.call_args[0][2]['DBNGINX_WEB_DB_DSN']

    def test_sqlite_default_and_legacy_connections(self):
        self.assertEqual(self.launch_config(), '/opt/tibridge-ce/data/metadata.db')
        for driver, legacy in [('sqlite', '/old/meta.db'), ('mysql', 'u:p@unix(/var/run/mysql.sock)/meta'),
                               ('pgsql', 'host=old user=u dbname=meta')]:
            with self.subTest(driver=driver):
                self.assertEqual(self.launch_config(DB_DRIVER=driver, DB_DSN=legacy), legacy)

    def test_mysql_raw_password_and_default_port(self):
        password = ' p@/%:#=$?& '
        dsn = self.launch_config(DB_DRIVER='mysql', DB_HOST='db.local', DB_SCHEMA='Meta',
                                 DB_USER='app', DB_PASSWORD=password)
        self.assertEqual(dsn, 'app:' + password + '@tcp(db.local:3306)/Meta?charset=utf8mb4&parseTime=true')

    def test_postgres_credentials_schema_and_ipv6(self):
        password = ' p@/%:#=$?& '
        for host in ('::1', '[::1]'):
            with self.subTest(host=host):
                value = urlsplit(self.launch_config(DB_DRIVER='pgsql', DB_HOST=host, DB_PORT='5433',
                                 DB_NAME='App DB', DB_SCHEMA='Case,"Sensitive', DB_USER='User@pg',
                                 DB_PASSWORD=password, DB_SSLMODE='verify-full'))
                self.assertEqual((value.hostname, value.port), ('::1', 5433))
                self.assertEqual((unquote(value.username), unquote(value.password)), ('User@pg', password))
                self.assertEqual(unquote(value.path), '/App DB')
                self.assertEqual(parse_qs(value.query), {'sslmode': ['verify-full'], 'search_path': ['"Case,""Sensitive"']})

    def test_postgres_defaults_keep_role_search_path(self):
        value = urlsplit(self.launch_config(DB_DRIVER='pgsql', DB_HOST='db', DB_NAME='meta', DB_USER='app'))
        self.assertEqual(value.port, 5432)
        self.assertEqual(parse_qs(value.query), {'sslmode': ['require']})

    def test_invalid_settings_fail_before_launch(self):
        base = dict(DB_DRIVER='mysql', DB_HOST='db', DB_NAME='meta', DB_USER='app', DB_PASSWORD='secret')
        for changes in [dict(DB_PORT='65536'), dict(DB_PORT='0'), dict(DB_HOST='db:3306'), dict(DB_HOST=''),
                        dict(DB_DRIVER='sqlite'), dict(DB_SCHEMA='other'), dict(DB_USER=''), dict(DB_NAME=''),
                        dict(DB_DSN='old'), dict(DB_SSLMODE='disable'), dict(DB_DRIVER='pgsql', DB_SSLMODE='other')]:
            with self.subTest(changes=changes), self.assertRaises(ValueError) as error:
                self.launch_config(**dict(base, **changes))
            self.assertNotIn('secret', str(error.exception))


if __name__ == '__main__':
    unittest.main()
