package consumer

import (
	consumeremail "worker-sender/internal/consumer/email"
	"worker-sender/internal/consumer/module"
)

var modules = []module.Entry{{Name: "email", Register: consumeremail.Register}}

func Modules() []module.Entry { return modules }
