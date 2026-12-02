"""
Shared by the replay tools. ``dev_url`` returns the SQLAlchemy URL of the DEVELOPMENT database copy
and refuses (raises) unless the connection it would use is verified to be that instance:

    host 127.0.0.1, port 3307, user hwi_dev, and ``SELECT @@port, @@datadir`` answers
    3307 and a datadir under /var/lib/mysql-backup

(the production server, the default local MySQL and the replica must never be reached). The password
is read from the ini file and is never printed or put on a command line. Standard library + MySQLdb only,
so it works in both the original server's environment and this one.
"""
import configparser
import os
from urllib.parse import quote_plus

DEFAULT_INI = os.path.expanduser('~/git/hwi/dev/.hydra/hydra.ini')


class NotTheDevDatabase(Exception):
    pass


def dev_url(ini=DEFAULT_INI):
    cfg = configparser.RawConfigParser()
    if not cfg.read(ini):
        raise NotTheDevDatabase('cannot read %s' % ini)
    section = cfg['mysqld'] if cfg.has_option('mysqld', 'user') else cfg['hydra_client']
    host, port, user = section['server_name'], str(section['port']), section['user']
    if (host, port, user) != ('127.0.0.1', '3307', 'hwi_dev'):
        raise NotTheDevDatabase('refusing: %s@%s:%s is not the dev instance (127.0.0.1:3307 as hwi_dev)'
                                % (user, host, port))
    import MySQLdb
    conn = MySQLdb.connect(host=host, port=3307, user=user, passwd=section['password'], db=section['db_name'])
    try:
        cur = conn.cursor()
        cur.execute('SELECT @@port, @@datadir')
        actual_port, datadir = cur.fetchone()
    finally:
        conn.close()
    if actual_port != 3307 or not datadir.startswith('/var/lib/mysql-backup'):
        raise NotTheDevDatabase('refusing: server answered port %s datadir %s' % (actual_port, datadir))
    return 'mysql+mysqldb://%s:%s@%s:%s/%s' % (user, quote_plus(section['password']), host, port,
                                               section['db_name'])


def connection(ini=DEFAULT_INI):
    """A verified MySQLdb connection to the dev database (for read-only sampling queries)."""
    dev_url(ini)  #verifies
    cfg = configparser.RawConfigParser()
    cfg.read(ini)
    section = cfg['mysqld'] if cfg.has_option('mysqld', 'user') else cfg['hydra_client']
    import MySQLdb
    return MySQLdb.connect(host='127.0.0.1', port=3307, user=section['user'], passwd=section['password'],
                           db=section['db_name'])
