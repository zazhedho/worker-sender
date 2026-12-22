package consumer

import "worker-sender/internal/consumer/module"

var modules = []module.Entry{}

func Modules() []module.Entry { return modules }
