"""Developer-only pseudo-terminal regression. Pass the installed executable."""
import fcntl
import os
from pathlib import Path
import pty
import select
import struct
import sys
import tempfile
import termios
import time

def run(cli, home, persistent):
    pid, fd = pty.fork()
    if not pid:
        os.environ.update(TERM="xterm", JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=2 -Duser.home="+str(home))
        fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 32, 140, 0, 0))
        os.execv(cli, [cli, "sql"] + (["--history"] if persistent else []))
    def wait(token=b"dt> "):
        buf=b""
        end=time.monotonic()+120
        while token not in buf:
            if time.monotonic()>end:
                raise AssertionError(buf[-600:])
            if select.select([fd],[],[],1)[0]:
                try:
                    part=os.read(fd,8192)
                except OSError:
                    part=b""
                if not part:
                    raise AssertionError(buf[-600:])
                buf+=part
        return buf
    def send(text,token=b"dt> "):
        os.write(fd,text)
        return wait(token)
    try:
        wait()
        assert b"SOURCE" in send(b"HELP\r")
        assert b"hive" in send(b"SHOW CONNECTORS\r")
        send(b"CLEAR\r")
        send(b"SELECT 1\r", b"...> ")
        send(b"\x03")
        if not persistent:
            send(b"CREATE TEMP VIEW d2 AS\r", b"...> ")
            send(b"SELECT 817 AS v;\r")
            assert b"817" in send(b"SEL\t* FROM d2;\r")
            assert b"817" in send(("SOURCE "+str(home/"read.sql")+"\r").encode())
            os.write(fd,b"SELECT sum(sin(id)) FROM range(1000000000);\r")
            time.sleep(3)
            assert b"CANCELLED" in send(b"\x03")
            assert b"817" in send(b"SELECT * FROM d2;\r")
        send(b"SELECT 151;\r")
        send(b"SELECT 'password=history_sentinel';\r")
        assert b"history_sentinel" not in send(b"HISTORY\r")
        os.write(fd,b"QUIT\r" if persistent else b"\x04")
        while select.select([fd],[],[],45)[0]:
            try:
                if not os.read(fd,8192):
                    break
            except OSError:
                break
        else:
            raise AssertionError("terminal did not exit")
        assert os.waitpid(pid,0)[1]==0
    finally:
        os.close(fd)

with tempfile.TemporaryDirectory() as d:
    home=Path(d)
    (home/"read.sql").write_text("SELECT * FROM d2;")
    history=home/".datatunnel/history"
    run(sys.argv[1],home,False)
    assert not history.exists()
    run(sys.argv[1],home,True)
    assert "SELECT 151;" in history.read_text()
    assert "history_sentinel" not in history.read_text()
    assert history.stat().st_mode & 0o077 == 0
    print("Terminal checks passed")
