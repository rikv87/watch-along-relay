# Watch Along relay — North Node

Meeting point for [Watch Along](https://github.com/rikv87) hosts that can't open a port (work,
school or shared networks). Host and guests connect *out* to this relay over HTTPS/WebSocket and it
passes the bytes between them. It stores nothing and logs no content.

- `/host?room=R&token=T`: the host's control line (the relay sends `{"open": sid}` per guest tunnel)
- `/hostdata?room=R&token=T&sid=S`: the host's side of one tunnel
- `/guest?room=R`: a guest's side of one tunnel

Inside a tunnel runs Watch Along's own room protocol, which needs the room secret, so a room id
alone gets you nothing. Room ids reach guests only inside the room note, which is encrypted with
the room password.

## Run

```
pip install -r requirements.txt
python relay.py          # listens on $PORT (default 10000)
```

On Render: Python web service, build `pip install -r requirements.txt`, start `python relay.py`.
