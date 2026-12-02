#pragma once
#include <bits/stdc++.h>
#include <future>
#include <thread>
#include <mutex>
#include <atomic>
#include <chrono>
#include <condition_variable>
using namespace std;

using TimePoint = std::chrono::system_clock::time_point;
using Duration = std::chrono::system_clock::duration;

class TaskCancelledException : public std::exception {
public:
    const char* what() const noexcept override {
        return "Task was cancelled";
    }
};



class TaskBase{
    public:
    virtual ~TaskBase()=default;
    virtual void call()=0;//pure virtual function..
    virtual void cancel() = 0;
};
template<typename T, typename ...Args>
class Task:public TaskBase{
    public:
    using ReturnType=std::invoke_result_t<T,Args...>;
    Task(T fn,Args ...args){
        obj=bind(fn,args...);
    }
    void cancel() override{
        pr.set_exception(std::make_exception_ptr(TaskCancelledException{}));

    }
    //here future type is deduced...
    future<ReturnType> getfuture(){
        return pr.get_future();
    }
    void call(){
        //check for void ..
        try{
            if constexpr(!std::is_void_v<ReturnType>){//know why i have to use constexpr here
                pr.set_value(obj());
            }
            else{
                obj();
                pr.set_value();
            }
        }
        catch(...){
            pr.set_exception(std::current_exception());
        }
        
        
    }
    public:
    function<ReturnType()>obj;
    promise<ReturnType>pr;//package_task...we can get future from the packaged_task...
    //call() is type of void can we have another function execute..
};

class TaskWrapper:public TaskBase{
    public:
    
    explicit TaskWrapper(){

    }
    template<typename T,typename ...Args>
    explicit TaskWrapper (Task<T,Args...> &&tk):t1(make_unique<Task<T,Args...>>(std::move(tk))){}
    template<typename T,typename ...Args>
    explicit TaskWrapper(T fn,Args ...args):t1(new Task<T,Args...>(fn,args...)){
    }
    TaskWrapper(const TaskWrapper&obj)=delete;
    TaskWrapper& operator=(const TaskWrapper & obj)=delete;
    TaskWrapper(TaskWrapper &&obj){
        t1=std::move(obj.t1);
    }
    TaskWrapper& operator=(TaskWrapper && obj){
        t1=std::move(obj.t1);
        return *this;
    }
    void cancel(){
        t1->cancel();
    }
    void operator()(){
        t1->call();
    }
    void call(){
        t1->call();
    }
    bool isNULL(){
        if(t1==nullptr){
            return true;
        }
        return false;
    }
    public:
    unique_ptr<TaskBase> t1;

};
enum Priority{
    LOW=0,
    MEDIUM=1,
    HIGH=2,
};
class SchedulingPolicy{
    public:
    virtual bool push(TaskWrapper&& tk,enum Priority p=Priority::HIGH)=0;
    virtual void stopTakingTask()=0;
    virtual void pop(TaskWrapper &tk)=0;

    virtual ~SchedulingPolicy()=default;

};
//now we have t

//should we introduce a condition variable..?
class QueuePolicy:public SchedulingPolicy{
    private:
    std::mutex m;
    std::condition_variable cv;
    std::queue<TaskWrapper>q1;
    std::atomic<bool>done{false};
    public:
    bool push(TaskWrapper &&fn,enum Priority p=Priority::HIGH){
        unique_lock<std::mutex>lk(m);
        //safe section...
        if(done){
            return false;//not taking any task..after done is changed...
        }
        q1.push(std::move(fn));
        cv.notify_one();
        return true;
    }
    void pop(TaskWrapper& Tk){
        unique_lock<std::mutex>lk(m);
        cv.wait(lk,[&](){
            return !q1.empty()|| this->done;
        });
        if(q1.empty()){
            return;
        }
        //if there are task take task execute it and then proceed to normal shut down..
        Tk=std::move(q1.front());
        q1.pop();
    }
    void stopTakingTask(){
        unique_lock<std::mutex>lk(m);
        if(done){
            return;
        }
        done=true;
        cv.notify_all();//notify the worker thread's that they can exist if there no work left in queue..
    }
    bool empty(){
        unique_lock<std::mutex>lk(m);
        return q1.size()==0?true:false;
    }
    int size(){
        unique_lock<std::mutex>lk(m);
        return q1.size();
    }
};
using Param=pair<TimePoint,pair<int,TaskWrapper>>;
struct comp{
    bool operator()(const pair<TimePoint,TaskWrapper >&p1,const pair<TimePoint,TaskWrapper>&p2){
        return p1.first>p2.first;
    }
};
struct comp1{
    bool operator()(const Param &p1,const Param &p2){
        return p1.first>p2.first;
    }
};

class PriorityPolicy:public SchedulingPolicy{
    private:
    priority_queue<pair<TimePoint,TaskWrapper>,vector<pair<TimePoint,TaskWrapper>>,comp>high;
    priority_queue<pair<TimePoint,TaskWrapper>,vector<pair<TimePoint,TaskWrapper>>,comp>low;
    std::condition_variable c;
    std::mutex m;
    bool done=false;
    public:
    bool push(TaskWrapper &&tk,enum Priority p=Priority::HIGH){
        unique_lock<std::mutex>lk(m);
        if(done){
            return false;//not taking any task..after done is changed...
        }
        auto t=std::chrono::system_clock::now();
        if(p==Priority::LOW){
            low.push(make_pair(t,std::move(tk)));

        }
        else{
            high.push(make_pair(t,std::move(tk)));
        }
        c.notify_one();
        return true;
    }
    void pop(TaskWrapper &tk){
        //design if high.size()
        std::unique_lock<std::mutex>lk(m);
        c.wait(lk,[&](){
            return !(high.empty() && low.empty()) || done;
        });
        //ignore the done ...parameter..
        if(high.empty() && low.empty()){
            //because we are here done has been changed..
            return;
        }
        auto t=std::chrono::system_clock::now();
        while(!low.empty() && ((t-low.top().first)>std::chrono::seconds(5))){
            //now we have time seconds..
            TaskWrapper& task =const_cast<TaskWrapper&>(low.top().second);
            high.push(make_pair(low.top().first,std::move(task)));
            low.pop();
        }
        if(!high.empty()){
            TaskWrapper& task =const_cast<TaskWrapper&>(high.top().second);
            tk=std::move(task);
            high.pop();
        }
        else{
            TaskWrapper& task =const_cast<TaskWrapper&>(low.top().second);
            tk=std::move(task);
            low.pop();
        }
    }
    void stopTakingTask(){
        
        std::unique_lock<std::mutex>lk(m);
        if(done){
            return ;
        }
        done=true;
        c.notify_all();
    }
    int size(){
        std::unique_lock<std::mutex>lk(m);
        return high.size()+low.size();
    }
    bool isEmpty(){
        std::unique_lock<std::mutex>lk(m);
        if(high.empty() && low.empty())
            return true;
        return false;
    }

};
enum Policy{
    QUEUE,
    PRIORITY
};
class Thread_Pool{
    
    atomic<int> task_id{0};
    atomic<bool> delayDone{false};
    set<int>s1;
    vector<std::thread>workerThreads;
    unique_ptr<SchedulingPolicy> TaskQueue;
    std::mutex m_Thread;
    std::thread t1;
    std::condition_variable cv;
    priority_queue<Param,vector<Param>,comp1>pq1;
    public:
    inline static int total_thread = 5;
    Thread_Pool(enum Policy p=Policy::QUEUE){
        if(p==Policy::QUEUE){
            TaskQueue=make_unique<QueuePolicy>();
        }
        else{
            TaskQueue=make_unique<PriorityPolicy>();
        }
        for(int i=0;i<total_thread;i++){
            workerThreads.emplace_back(&Thread_Pool::runWorkerLoop,this);
            //send the function to run...
        }
        t1=std::thread(&Thread_Pool::pushDelayTask,this);
    }
    template<typename T,typename...Args>
    future<invoke_result_t<T,Args...>> submitTask(enum Priority p,T fn,Args ...args){
        Task<T,Args...> t1=Task(fn,args...);
        future<invoke_result_t<T,Args...>> f=t1.getfuture();
        TaskWrapper task=TaskWrapper(std::move(t1));
        bool submitted=TaskQueue->push(std::move(task),p);
        
        if(!submitted){
            throw std::runtime_error("Thread pool is shutdown not taking task");
        }
        
        //now that if after push the task is not submitted..
        return f;
    }
    template<typename T,typename...Args>
    future<invoke_result_t<T,Args...>> submitTask(T fn,Args ...args){
        Task<T,Args...> t1=Task(fn,args...);
        future<invoke_result_t<T,Args...>> f=t1.getfuture();
        TaskWrapper task=TaskWrapper(std::move(t1));
        bool submitted=TaskQueue->push(std::move(task),Priority::HIGH);
        
        if(!submitted){
            throw std::runtime_error("Thread pool is shutdown not taking task");
        }
        
        //now that if after push the task is not submitted..
        return f;
    }
    void submitTask(TaskWrapper &&tk){
        TaskQueue->push(std::move(tk));
    }
    
    void runWorkerLoop(){
        //if done state is changed...if there still task..i want thread complete the task 
        while(true){
            TaskWrapper tk;
            TaskQueue->pop(tk);
            if(tk.isNULL()){
                break;
            }
            tk();
        }
    }
    void shutdown(){
        {
            lock_guard<mutex> lk(m_Thread);
            delayDone = true;
        }
        cv.notify_all();          // wake pushDelayTask so it starts draining
        if (t1.joinable()) {
            t1.join();             // block here until ALL pending delayed tasks
        }                           
        this->TaskQueue->stopTakingTask();
    }
    template<typename T,typename ...Args>
    pair<int,future<invoke_result_t<T,Args...>>>delaySubmit(Duration t,T fn,Args ...args){
        unique_lock<std::mutex>lk(m_Thread);
        if(delayDone){
            return make_pair(-1,future<invoke_result_t<T,Args...>>());
        }
        task_id++;
        TimePoint t1=std::chrono::system_clock::now();
        t1=t1+t;
        Task<T,Args...> task=Task(fn,args...);
        future<invoke_result_t<T,Args...>>fu=task.getfuture();
        TaskWrapper wrapper(std::move(task));
        s1.insert(task_id);
        int id=task_id.load();
        pq1.push(make_pair(t1,make_pair(id,std::move(wrapper))));
        cv.notify_one();
        return make_pair(id,std::move(fu));
    }

    bool cancelTask(int id){
        unique_lock<mutex> lk(m_Thread);
        if(s1.find(id)==s1.end()){
            return false;
        }
        s1.erase(id);
        return true;
    }
    ~Thread_Pool(){
        shutdown();
        for(int i=0;i<workerThreads.size();i++){
            workerThreads[i].join();
        }
    }
    private:
    void pushDelayTask() {
        unique_lock<mutex> lk(m_Thread);
        while (!delayDone || !pq1.empty()) {
            if (pq1.empty()) {
                // nothing scheduled — sleep until notified (new task, cancel, or shutdown)
                cv.wait(lk, [this]{ return delayDone || !pq1.empty(); });
                continue;
            }
            auto nextDue = pq1.top().first;
            // sleep until the next task is due, OR until notified early
            if (cv.wait_until(lk, nextDue, [this,nextDue]{ return pq1.empty() || pq1.top().first != nextDue; })) {
                continue; // woke early due to notify (new earlier task, cancel, etc.) — re-check
            }
            // timed out naturally: task is due
            auto id = pq1.top().second.first;
            TaskWrapper task=std::move(const_cast<TaskWrapper&>(pq1.top().second.second));;
            bool shouldSubmit = false;
            if (s1.count(id)) {
                s1.erase(id);
                shouldSubmit = true;
            }
            else{
                task.cancel();
            }
            pq1.pop();
            if (shouldSubmit) {
                lk.unlock();
                submitTask(std::move(task));
                lk.lock();
            }
        }
    }
};

//how to erase the packet when the delete called not later..

