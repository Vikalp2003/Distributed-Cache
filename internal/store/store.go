package store

import (
	"sync"
	"time"
)

type Item struct{
	Value string
	ExpireAt time.Time
	HasTTL bool
}


type Store struct{
	mu sync.RWMutex
	data map[string]Item
}

func New() *Store{
	return &Store{
		data: make(map[string]Item),
	}
}

func (s *Store) Set(key, value string){
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = Item{
		Value: value,
		HasTTL: false,
	}
}

func (s *Store) Get(key string) (string, bool){
	s.mu.RLock()
	item,ok := s.data[key]
	s.mu.RUnlock()

	if !ok {
		return "", false
	}

	if item.HasTTL && time.Now().After(item.ExpireAt){
		s.mu.Lock()
		delete(s.data,key)
		defer s.mu.Unlock()
		return "",false
	}

	return  item.Value, true
}
	


func (s *Store) Del(key string) bool{
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[key]; !ok {
		return false
	}
	delete(s.data,key)
	return true
}


func (s *Store) Expire(key string, ttl time.Duration) bool{
	s.mu.Lock()
	defer s.mu.Unlock()

	item, ok := s.data[key]
	if !ok {
		return false
	}

	item.HasTTL = true
	item.ExpireAt = time.Now().Add(ttl)
	s.data[key] = item
	return true	
}

func (s *Store) CleanUpExpire(){
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	for key,item := range s.data {
		if item.HasTTL && now.After(item.ExpireAt){
			delete(s.data,key)
		}
	}
}

// func (s *Store) TTL(key string) (int64, int){
// 	s.mu.RLock()
// 	item, ok := s.data[key]
// 	defer s.mu.RUnlock()

// 	if !ok {
// 		return 0,-2 //key does not exist
// 	}
// 	if !item.HasTTL{
// 		return 0,-1 //exists, no ttl
// 	}

// 	now := time.Now()

// 	if now.After(item.ExpireAt){
// 		//lazy delete
// 		s.mu.Lock()
// 		delete(s.data,key)
// 		s.mu.Unlock()
// 		return 0, -2
// 	}

// 	remaining := item.ExpireAt.Sub(now).Seconds()
// 	return int64(remaining), 1
// }



func (s *Store) TTL(key string) (int64, int) {
    s.mu.RLock()
    item, ok := s.data[key]
    s.mu.RUnlock()

    if !ok {
        return 0, -2 // key does not exist
    }
    if !item.HasTTL {
        return 0, -1 // exists, no ttl
    }

    now := time.Now()
    if now.After(item.ExpireAt) {
        // lazy delete
        s.mu.Lock()
        delete(s.data, key)
        s.mu.Unlock()
        return 0, -2
    }

    remaining := item.ExpireAt.Sub(now).Seconds()
    return int64(remaining), 1
}

func (s *Store) Flush() {
    s.mu.Lock()
    defer s.mu.Unlock()
    s.data = make(map[string]Item)
}