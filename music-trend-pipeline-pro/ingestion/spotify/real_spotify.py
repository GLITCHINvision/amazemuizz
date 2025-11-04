import os, time, requests, random
from tenacity import retry, wait_exponential, stop_after_attempt
from dotenv import load_dotenv
from pydantic import BaseModel, Field
from typing import Optional, Dict
from kafka.producer_utils import produce

class MusicEvent(BaseModel):
    source: str = Field(..., description="spotify|youtube|twitter")
    song_id: str
    artist_id: str
    song_title: str
    artist_name: str
    genre: Optional[str] = None
    count: float = 0
    timestamp: float
    meta: Optional[dict] = None

load_dotenv()
TOPIC = "spotify_events"

def _auth():
    cid = os.getenv("SPOTIFY_CLIENT_ID")
    sec = os.getenv("SPOTIFY_CLIENT_SECRET")
    if not cid or not sec:
        raise RuntimeError("Missing Spotify creds.")
    r = requests.post("https://accounts.spotify.com/api/token",
                      data={"grant_type":"client_credentials"},
                      auth=(cid, sec))
    r.raise_for_status()
    return r.json()["access_token"]

@retry(wait=wait_exponential(min=1, max=60), stop=stop_after_attempt(5))
def fetch_top_tracks(token):
    headers = { "Authorization": "Bearer " + token }
    r = requests.get("https://api.spotify.com/v1/browse/new-releases?limit=10", headers=headers, timeout=20)
    r.raise_for_status()
    return r.json()

def run():
    token = _auth()
    while True:
        data = fetch_top_tracks(token)
        albums = data.get("albums",{}).get("items", [])
        for alb in albums:
            name = alb.get("name", "Unknown")
            artist = (alb.get("artists") or [{}])[0].get("name", "Unknown")
            sid = alb.get("id","s_unknown")
            aid = (alb.get("artists") or [{}])[0].get("id","a_unknown")
            ev = MusicEvent(
                source="spotify", song_id=sid, artist_id=aid,
                song_title=name, artist_name=artist, genre=None,
                count=random.randint(100, 400), timestamp=time.time(),
                meta={"album_type": alb.get("album_type")}
            ).dict()
            produce(TOPIC, ev)
        time.sleep(60)

if __name__ == "__main__":
    print("Real Spotify producer ->", TOPIC)
    run()
