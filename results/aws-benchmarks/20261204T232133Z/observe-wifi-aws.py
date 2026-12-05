"""Retain sanitized Wi-Fi transition and route observations alongside an unchanged command."""
import argparse
import importlib.util
import json
from pathlib import Path
import re
import signal
import subprocess
from tempfile import TemporaryFile
from time import sleep

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("wifi", HERE / "wifi-preflight-aws.py")
wifi = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wifi)
it=wifi.it


def main():
    cli=argparse.ArgumentParser(description=__doc__)
    cli.add_argument("evidence",type=Path)
    cli.add_argument("command",nargs=argparse.REMAINDER)
    args=cli.parse_args()
    command=args.command[1:] if args.command and args.command[0]=="--" else args.command
    assert command
    folder=args.evidence.resolve()
    folder.relative_to(HERE)
    folder.mkdir(exist_ok=False)
    nic,routes=wifi.paths_snapshot()
    it.save(folder,"source-network.json",{"source":"Mac Wi-Fi","utc":it.iso(it.now()),"interface":nic,"routes":routes})
    with TemporaryFile(mode="w+t",dir="/private/tmp") as native, (folder/"mac-wifi.stderr").open("w") as errors:
        monitor=subprocess.Popen(["/usr/bin/log","stream","--level","info","--style","ndjson","--predicate",
                                  '(subsystem BEGINSWITH[c] "com.apple.wifi")'],stdout=native,stderr=errors)
        sender=subprocess.Popen(command,stdin=subprocess.DEVNULL)
        try:
            with (folder/"interface-observations.jsonl").open("w",buffering=1) as log:
                while sender.poll() is None:
                    try:
                        response=wifi.command("/sbin/ifconfig",nic)
                        sample={"utc":it.iso(it.now()),"interface":wifi.interface(wifi.HOSTS["processing"]),
                                "active":bool(re.search(r"status:\s*active",response))}
                    except (RuntimeError,subprocess.SubprocessError) as error:
                        sample={"utc":it.iso(it.now()),"error":str(error)}
                    log.write(json.dumps(sample)+"\n")
                    sleep(5)
        except KeyboardInterrupt:
            sender.send_signal(signal.SIGINT)
            sender.wait(timeout=35)
            return 130
        finally:
            if monitor.poll() is None:
                monitor.terminate()
                monitor.wait(timeout=8)
            it.save(folder,"mac-wifi-events.json",wifi.link_events(native,nic))
    return sender.returncode


if __name__=="__main__":
    raise SystemExit(main())
