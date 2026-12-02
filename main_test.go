package main

import (
 "errors"
 "fmt"
 "io"
 "log/slog"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "strings"
 "sync"
 "time"
 "testing"
)

func testEngine(dir string, size int) *engine {
 if err:=os.MkdirAll(filepath.Join(dir,"events"),0700); err!=nil {panic(err)}
 e := &engine{dir:dir,queue:make(chan event,size),pending:make(map[string]bool),logger:slog.New(slog.NewTextHandler(io.Discard,nil))}
 e.deliver=func(item event) error { return persist(e.path(item.ID,"done"),item.Data) }
 return e
}

func post(e *engine,id string,value int) int {
 w:=httptest.NewRecorder()
 e.routes().ServeHTTP(w,httptest.NewRequest(http.MethodPost,"/v1/events",strings.NewReader(fmt.Sprintf(`{"id":%q,"data":%d}`,id,value))))
 return w.Code
}

func TestBackpressureAndRestartReplay(t *testing.T) {
 dir := t.TempDir()
 before := testEngine(dir,1)
 for _, c := range []struct{id string; data, want int}{{"one",1,202},{"one",1,202},{"one",2,409},{"two",2,429}} {
  if status:=post(before,c.id,c.data);status!=c.want {t.Fatalf("%s: got %d want %d",c.id,status,c.want)}
 }
 after:=testEngine(dir,1)
 if err:=after.start(4);err!=nil {t.Fatal(err)}
 close(after.queue)
 after.workers.Wait()
 got,err:=os.ReadFile(after.path("one","done"))
 if err!=nil || string(got)!="1" {t.Fatalf("replay outcome %q: %v",got,err)}
 if _,err:=os.Stat(after.path("two","event"));!errors.Is(err,os.ErrNotExist){t.Fatalf("overloaded request left a journal record: %v",err)}
}

func TestRetriesAndDeadLetter(t *testing.T) {
 e:=testEngine(t.TempDir(),4)
 attempts:=0
 e.deliver=func(event) error {attempts++;return errors.New("injected outage")}
 if err:=e.start(1);err!=nil {t.Fatal(err)}
 if status:=post(e,"outage",1);status!=202 {t.Fatal(status)}
 close(e.queue)
 e.workers.Wait()
 if attempts!=3 || e.dead.Load()!=1 {t.Fatalf("attempts=%d dead=%d",attempts,e.dead.Load())}
 if _,err:=os.Stat(e.path("outage","dead"));err!=nil {t.Fatal(err)}
}

func TestConcurrentAdmission(t *testing.T) {
 e := testEngine(t.TempDir(),128)
 if err:=e.start(8);err!=nil {t.Fatal(err)}
 var submitters sync.WaitGroup
 for i:=0;i<64;i++ {
  submitters.Add(1)
  go func(){
   defer submitters.Done()
   id:=fmt.Sprintf("event-%d",i)
   if status:=post(e,id,i);status!=202 {t.Errorf("%s status %d",id,status)}
   if status:=post(e,id,i);status!=202 {t.Errorf("%s duplicate status %d",id,status)}
  }()
 }
 submitters.Wait()
 close(e.queue)
 e.workers.Wait()
 if accepted:=e.accepted.Load();accepted!=64 {t.Errorf("accepted %d events",accepted)}
 if completed:=e.completed.Load();completed!=64 {t.Errorf("completed %d events",completed)}
}

func TestBreakerHalfOpen(t *testing.T) {
 var circuit breaker
 for range 3 {
  if circuit.acquire() {t.Fatal("closed circuit returned a probe")}
  circuit.record(false,errors.New("injected outage"))
 }
 if circuit.until.IsZero() {t.Fatal("breaker did not open")}
 circuit.until=time.Now().Add(-time.Second)
 if !circuit.acquire() {t.Fatal("expired circuit did not return a half-open probe")}
 circuit.record(true,nil)
 if circuit.acquire() || !circuit.until.IsZero() {t.Fatal("successful probe did not close circuit")}
}

func BenchmarkJournalAdmission(b *testing.B) {
 e := testEngine(b.TempDir(),256)
 if err:=e.start(8);err!=nil{b.Fatal(err)}
 b.ReportAllocs()
 b.ResetTimer()
 for i:=0;i<b.N;i++ {
  id:=fmt.Sprintf("event-%d",i)
  status:=post(e,id,i)
  for status==429 {status=post(e,id,i)}
  if status!=202 {b.Fatalf("status %d",status)}
 }
 close(e.queue)
 e.workers.Wait()
}
