"""Only skip the cloud publisher for a current successful local publication."""
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys, os, json

def needs(job, now):
    if job=="trains":
        data=json.loads(Path("data/cobh-trains.json").read_text())
        age=now-datetime.fromisoformat(data["updated_at"].replace("Z","+00:00"))
        return data.get("ok") is not True or not timedelta(0)<=age<timedelta(minutes=5)
    stamp=datetime.fromisoformat(Path(".last-"+job+"-refresh").read_text().strip())
    if job=="calendar":
        due=now.replace(hour=now.hour//3*3,minute=17,second=0,microsecond=0)
        if due>now: due-=timedelta(hours=3)
    else:
        due=now.replace(hour=6,minute=47,second=0,microsecond=0)-timedelta(days=now.weekday())
        if due>now: due-=timedelta(days=7)
    return not due<=stamp<=now+timedelta(minutes=15)

if __name__=="__main__":
    try:
        run=needs(sys.argv[1],datetime.now(timezone.utc))
    except (OSError,ValueError,TypeError,KeyError):
        run=True
    print("Cloud execution required:",run)
    with open(os.environ["GITHUB_OUTPUT"],"a") as out:
        print("run="+str(run).lower(),file=out)
