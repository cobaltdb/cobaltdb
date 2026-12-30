import sys, importlib.util, warnings
from pathlib import Path
sys.dont_write_bytecode=True
spec=importlib.util.spec_from_file_location("audit_sdk",Path(__file__).resolve().parent/"cobaltdb.py")
sdk=importlib.util.module_from_spec(spec)
with warnings.catch_warnings():
 warnings.simplefilter("ignore");spec.loader.exec_module(sdk)
class FakeCursor:
 def __init__(self,error,close_error=False):self.error=error;self.closed=False;self.close_error=close_error
 def execute(self,*args):
  if self.error:raise self.error
 def close(self):
  self.closed=True
  if self.close_error:raise RuntimeError("close failed")
class FakeConn:
 def __init__(self,c):self.c=c
 def cursor(self):return self.c
def case(i):
 error=None if i==0 else ValueError("execution failed")
 cur=FakeCursor(error,i==3);conn=sdk.Connection(FakeConn(cur))
 if i==0:
  result=conn.execute("SELECT 1");safe=not cur.closed;result.close();return safe
 try:conn.execute("SELECT 1")
 except ValueError as exc:return str(exc)=="execution failed" and cur.closed
 except Exception:return False
 return False

failed=False
for i in range(4):
 got=case(i);print(i,"EXPECTED:",True,"ACTUAL:",got)
 if not got:
  if i==0:raise RuntimeError("control failed")
  failed=True
if failed:
 print("PROBLEM CONFIRMED");sys.exit(1)
print("FIX VERIFIED")
