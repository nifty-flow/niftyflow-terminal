"""Real burst regression: a draining reader must not be starved by fan-out."""
import socket
import threading
import time

import pytest

from collectors.local_ipc import Publisher,encode,receive


@pytest.mark.skipif(not hasattr(socket,'AF_UNIX'),reason='Real Unix sockets required')
def test_250_quote_bursts_do_not_starve_a_draining_terminal(tmp_path):
    publisher=Publisher(tmp_path/'market.sock')
    assert publisher.client_capacity==128
    publisher.start()
    sock=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
    sock.settimeout(5)
    received=[]; failures=[]
    def drain():
        try:
            while len(received)<5000: received.append(receive(sock))
        except (OSError,EOFError) as exc: failures.append(type(exc).__name__)
    thread=threading.Thread(target=drain)
    try:
        sock.connect(str(publisher.path))
        sock.sendall(encode(dict(schema_version=1,event_type='subscribe',consumer='terminal')))
        hello=receive(sock); thread.start()
        for burst in range(20):
            ts=int(time.time()*1000)
            for i in range(250):
                assert publisher.publish('equity_quote',dict(ltp=100,volume=burst*250+i),ts,1000+i%50,1)
            time.sleep(.05)
        thread.join(timeout=5)
        assert not thread.is_alive() and not failures
        assert len(received)==5000
        assert [e['sequence'] for e in received]==list(range(hello['sequence']+1,hello['sequence']+5001))
        assert [e['payload']['volume'] for e in received]==list(range(5000))
        health=publisher.health()
        assert health.get('publisher_drops',0)==health.get('subscriber_drops',0)==0
        record=health['consumer_details'][0]
        assert record['queue_high_water']<=128
        assert record['max_queue_residence_ms']<2500
        assert record['sent_bytes']>0 and record['send_calls']<record['sent']
    finally:
        try: sock.shutdown(socket.SHUT_RDWR)
        except OSError: pass
        sock.close(); publisher.stop()
        if thread.ident: thread.join(timeout=5)
