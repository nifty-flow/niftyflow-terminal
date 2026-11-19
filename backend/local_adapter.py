"""Credential-free local feed adapter. Importing this never imports the Dhan SDK."""
import os
from collectors.local_ipc import Subscriber


def normalize_futures(response):
    normalized = dict(response)
    normalized.update(ltp=response.get('LTP', response.get('ltp')),
                      ltq=response.get('LTQ', response.get('ltq')),
                      ltt=response.get('LTT', response.get('ltt')),
                      volume=response.get('volume', response.get('Volume')),
                      open_interest=response.get('OI', response.get('open_interest')))
    bids, asks = [], []
    for row in response.get('depth', []) or []:
        if not isinstance(row, dict): continue
        for key, prices in (('bid_price', bids), ('ask_price', asks)):
            try:
                value = float(row.get(key))
                if value > 0: prices.append(value)
            except (TypeError, ValueError): pass
    normalized.update(best_bid_price=max(bids) if bids else None,
                      best_ask_price=min(asks) if asks else None)
    return normalized


class LocalAdapter:
    def __init__(self, on_depth, on_futures, on_spot, on_status, on_reset, on_options=None):
        self.on_depth, self.on_futures, self.on_spot = on_depth, on_futures, on_spot
        self.on_status = on_status
        self.on_options = on_options
        self.collector_health = {}
        self.collector_health_ts_ms = None
        self.last_status = None
        self.subscriber = Subscriber(os.getenv('NIFTYFLOW_IPC_PATH', '/run/niftyflow-feed/market.sock'),
                                     self.on_event, on_reset, self.status)

    def status(self, payload):
        if 'collector' in payload:
            self.collector_health = dict(payload['collector'])
            self.collector_health_ts_ms = payload.get('received_ts_ms')
        state = payload.get('state', 'DISCONNECTED').lower()
        if state == self.last_status: return
        self.last_status = state
        for stream in ('depth', 'market'):
            self.on_status(stream, state, None)

    def on_event(self, event):
        stream, payload, ts = event['stream'], event['payload'], event['received_ts_ms']
        if stream == 'depth':
            self.on_depth(payload['side'], payload['rows'], ts)
        elif stream == 'futures':
            row = normalize_futures(payload)
            # Trusted transport timestamp is passed only by this adapter; the
            # app uses the existing replay timestamp seam without engine edits.
            row['__local_received_ts_ms'] = ts
            row['__local_futures_identity'] = {
                'security_id': event.get('security_id'),
                'exchange_segment': event.get('exchange_segment'),
            }
            row['__local_ipc_ref'] = {'epoch':event.get('epoch'),'sequence':event.get('sequence')}
            self.on_futures(row)
        elif stream == 'spot':
            self.on_spot({**payload, '__local_received_ts_ms': ts})
        elif stream == 'option_chain' and self.on_options is not None:
            self.on_options({**payload, '__local_received_ts_ms': ts,
                             '__local_stream':'option_chain',
                             '__local_ipc_ref':{'epoch':event.get('epoch'),'sequence':event.get('sequence')}})
        elif stream == 'option_quote' and self.on_options is not None:
            self.on_options({**payload, '__local_received_ts_ms': ts,
                             '__local_stream':'option_quote',
                             '__local_ipc_ref':{'epoch':event.get('epoch'),'sequence':event.get('sequence')}})

    def start(self): self.subscriber.start()
    def stop(self): self.subscriber.stop()


def create_adapter(*, source, **callbacks):
    if source == 'local':
        return LocalAdapter(**callbacks)
    if source == 'dhan':
        from .dhan_adapter import DhanAdapter
        callbacks.pop('on_reset', None)
        callbacks.pop('on_options', None)
        return DhanAdapter(**callbacks)
    raise ValueError('NIFTYFLOW_FEED_SOURCE must be local or dhan')
