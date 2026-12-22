package consumer

import (
	consumeremail "worker-sender/internal/consumer/email"
	"worker-sender/internal/consumer/module"
	domainemail "worker-sender/internal/domain/email"
)

var modules = []module.Entry{{Name: "email", Queues: consumeremail.QueueNames(domainemail.Policy()), Register: consumeremail.Register}}

func Modules() []module.Entry { return modules }
