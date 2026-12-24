package arp

import "reflect"

func reflectType[T any]() reflect.Type {
	var zero T
	return reflect.TypeOf(zero)
}

func typeName[T any]() string {
	return reflect.TypeOf((*T)(nil)).Elem().String()
}
