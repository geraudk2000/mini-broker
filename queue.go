package broker

type Queue struct {
	items []int
}

func NewQueue() *Queue {
	return &Queue{}
}

func (q *Queue) Put(item int) {

	q.items = append(q.items, item)

}

func (q *Queue) Get() (int, bool) {

	if q.Len() == 0 {

		return 0, false

	} else {

		value := q.items[0]
		q.items = q.items[1:]

		return value, true
	}

}

func (q *Queue) Len() int {

	return len(q.items)
}
