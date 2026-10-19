"""Sanitized read-only production TLS metadata; no URLs, credentials or market rows."""
IDENTIFIED = {'inode': '3288459',
 'local': ['10.0.0.126', 49286],
 'owners': [{'cgroup': '0::/system.slice/snap.oracle-cloud-agent.oracle-cloud-agent.service',
             'executable': '/snap/oracle-cloud-agent/94/plugins/gomon/gomon',
             'pid': 1410,
             'units': ['snap.oracle-cloud-agent.oracle-cloud-agent.service']}],
 'remote': ['129.148.134.53', 443],
 'state': '01'}
UNATTRIBUTED = {'inode': '3288459',
 'local': ['10.0.0.126', 49286],
 'owners': [],
 'remote': ['129.148.134.53', 443],
 'state': '01'}
# The socket was absent from the subsequent ss observation.
DISAPPEARED = {}
