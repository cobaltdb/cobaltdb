import sys, importlib.util, warnings
from pathlib import Path
sys.dont_write_bytecode=True
spec=importlib.util.spec_from_file_location("audit_sdk",Path(__file__).resolve().parent/"cobaltdb.py")
sdk=importlib.util.module_from_spec(spec)
with warnings.catch_warnings():
 warnings.simplefilter("ignore");spec.loader.exec_module(sdk)
import types
def case(i):
 parent=types.ModuleType("mysql");parent.__path__=[]
 connector=types.ModuleType("mysql.connector");other=types.ModuleType("pymysql");fallback=[]
 def first(**kwargs):
  if i==1:raise ImportError("driver internal dependency")
  return object()
 def second(**kwargs):
  fallback.append(1)
  if i==3:raise ImportError("fallback internal dependency")
  return object()
 connector.connect=first;other.connect=second
 if i<2:parent.connector=connector
 saved={key:sys.modules.get(key) for key in ["mysql","mysql.connector","pymysql"]}
 try:
  sys.modules["mysql"]=parent;sys.modules["mysql.connector"]=connector if i<2 else None;sys.modules["pymysql"]=other
  try:result=sdk.connect()
  except ImportError as exc:
   return i in (1,3) and str(exc)==("driver internal dependency" if i==1 else "fallback internal dependency") and len(fallback)==(1 if i==3 else 0)
  return i in (0,2) and result.driver_name==("mysql-connector" if i==0 else "pymysql")
 finally:
  for key,value in saved.items():
   if value is None:sys.modules.pop(key,None)
   else:sys.modules[key]=value

failed=False
for i in range(4):
 got=case(i);print(i,"EXPECTED:",True,"ACTUAL:",got)
 if not got:
  if i==0:raise RuntimeError("control failed")
  failed=True
if failed:
 print("PROBLEM CONFIRMED");sys.exit(1)
print("FIX VERIFIED")
