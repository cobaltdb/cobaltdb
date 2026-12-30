import sys, importlib.util, warnings
from pathlib import Path
sys.dont_write_bytecode=True
spec=importlib.util.spec_from_file_location("audit_sdk",Path(__file__).resolve().parent/"cobaltdb.py")
sdk=importlib.util.module_from_spec(spec)
with warnings.catch_warnings():
 warnings.simplefilter("ignore");spec.loader.exec_module(sdk)
class Fake:
 def execute(self,*args):self.args=args
 def fetchmany(self,*args):return args
f=Fake();c=sdk.Cursor(f)
def case(i):
 if i==0:return c.fetchmany(2)==(2,)
 if i==1:return c.fetchmany(0)==(0,)
 if i==2:c.execute("SELECT 1",[]);return f.args==("SELECT 1",[])
 c.execute("SELECT 1",{});return f.args==("SELECT 1",{})

failed=False
for i in range(4):
 got=case(i);print(i,"EXPECTED:",True,"ACTUAL:",got)
 if not got:
  if i==0:raise RuntimeError("control failed")
  failed=True
if failed:
 print("PROBLEM CONFIRMED");sys.exit(1)
print("FIX VERIFIED")
