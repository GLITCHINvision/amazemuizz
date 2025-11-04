import os, time, random
from dotenv import load_dotenv

from pydantic import BaseModel, Field
from typing import Optional, Dict

class MusicEvent(BaseModel):
    source: str = Field(..., description="spotify|youtube|twitter")
    song_id: str
    artist_id: str
    song_title: str
    artist_name: str
    genre: Optional[str] = None
    count: float = 0
    timestamp: float
    meta: Optional[Dict] = None

from kafka.producer_utils import produce

TOPIC = "spotify_events"
load_dotenv()

def run():
    songs = [
        ("s1", "a1", "Midnight Echoes", "Aarya Verma", "Indie"),
        ("s2", "a2", "Neon Skyline", "DJ Kavya", "EDM"),
        ("s3", "a3", "Monsoon Raga", "R. Iyer", "Classical"),
    ]
    while True:
        sid, aid, stitle, aname, genre = random.choice(songs)
        ev = MusicEvent(
            source="spotify", song_id=sid, artist_id=aid,
            song_title=stitle, artist_name=aname, genre=genre,
            count=random.randint(50, 500), timestamp=time.time(),
            meta={"region": random.choice(["IN","US","UK"])}
        ).dict()
        produce(TOPIC, ev)
        time.sleep(1.0)

if __name__ == "__main__":
    print("Mock Spotify producer ->", TOPIC)
    run()
