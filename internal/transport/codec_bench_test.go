package transport_test

// CPU cost of the serialization alone (no network, no DB):
//   go test ./internal/transport -bench . -benchmem
import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/ybray-almat/imagehost/gen/imagemeta/v1"
	"github.com/ybray-almat/imagehost/internal/domain"
	"github.com/ybray-almat/imagehost/internal/transport/restapi"
)

func sampleJSON() restapi.ImageJSON {
	return restapi.ImageJSON{
		ImageID: 18234567, PublicID: "aZ3kP9qL0x", OwnerID: 734, Status: domain.StatusReady, Privacy: domain.PrivacyPublic,
		Title: "Sunset over Almaty #734", Description: "Shot from Kok-Tobe, golden hour. Mountains and city lights.",
		Tags: []string{"nature", "travel", "almaty"}, SizeBytes: 2_134_000, Width: 4032, Height: 3024,
		SHA256: bytes.Repeat([]byte{7}, 32), ContentType: "image/jpeg", Version: 2, CreatedAt: time.Now(),
		ViewCount: 1234, ShareURL: "https://img.example/i/aZ3kP9qL0x",
		Variants: []domain.Variant{
			{Name: "thumb", URL: "https://cdn.imagehost.example/u/734/aZ3kP9qL0x/thumb.webp", Width: 256, Height: 256},
			{Name: "medium", URL: "https://cdn.imagehost.example/u/734/aZ3kP9qL0x/medium.webp", Width: 1024, Height: 768},
			{Name: "original", URL: "https://cdn.imagehost.example/u/734/aZ3kP9qL0x/original.webp", Width: 4032, Height: 3024},
		},
	}
}

func samplePB() *pb.Image {
	j := sampleJSON()
	out := &pb.Image{ImageId: j.ImageID, PublicId: j.PublicID, OwnerId: j.OwnerID, Status: pb.ImageStatus_IMAGE_STATUS_READY,
		Privacy: pb.Privacy_PRIVACY_PUBLIC, Title: j.Title, Description: j.Description, Tags: j.Tags, SizeBytes: j.SizeBytes,
		Width: j.Width, Height: j.Height, Sha256: j.SHA256, ContentType: j.ContentType, Version: j.Version,
		CreatedAt: timestamppb.New(j.CreatedAt), ViewCount: j.ViewCount, ShareUrl: j.ShareURL}
	for _, v := range j.Variants {
		out.Variants = append(out.Variants, &pb.Variant{Name: v.Name, Url: v.URL, Width: v.Width, Height: v.Height})
	}
	return out
}

func list20PB() *pb.ListImagesResponse {
	r := &pb.ListImagesResponse{NextCursor: "AAYEb2X1c0AAAAAAARZ8Pw"}
	for i := 0; i < 20; i++ {
		r.Images = append(r.Images, samplePB())
	}
	return r
}

func list20JSON() restapi.ListResponse {
	r := restapi.ListResponse{NextCursor: "AAYEb2X1c0AAAAAAARZ8Pw"}
	for i := 0; i < 20; i++ {
		r.Images = append(r.Images, sampleJSON())
	}
	return r
}

func TestPayloadSizes(t *testing.T) {
	pbOne, _ := proto.Marshal(samplePB())
	jsOne, _ := json.Marshal(sampleJSON())
	pbL, _ := proto.Marshal(list20PB())
	jsL, _ := json.Marshal(list20JSON())
	t.Logf("Image:       protobuf %4d B | json %4d B | -%.0f%%", len(pbOne), len(jsOne), 100-100*float64(len(pbOne))/float64(len(jsOne)))
	t.Logf("List(20):    protobuf %4d B | json %4d B | -%.0f%%", len(pbL), len(jsL), 100-100*float64(len(pbL))/float64(len(jsL)))
}

func BenchmarkMarshalImageProto(b *testing.B) {
	m := samplePB()
	for i := 0; i < b.N; i++ {
		_, _ = proto.Marshal(m)
	}
}

func BenchmarkMarshalImageJSON(b *testing.B) {
	m := sampleJSON()
	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(m)
	}
}

func BenchmarkUnmarshalImageProto(b *testing.B) {
	data, _ := proto.Marshal(samplePB())
	for i := 0; i < b.N; i++ {
		var m pb.Image
		_ = proto.Unmarshal(data, &m)
	}
}

func BenchmarkUnmarshalImageJSON(b *testing.B) {
	data, _ := json.Marshal(sampleJSON())
	for i := 0; i < b.N; i++ {
		var m restapi.ImageJSON
		_ = json.Unmarshal(data, &m)
	}
}

func BenchmarkMarshalList20Proto(b *testing.B) {
	m := list20PB()
	for i := 0; i < b.N; i++ {
		_, _ = proto.Marshal(m)
	}
}

func BenchmarkMarshalList20JSON(b *testing.B) {
	m := list20JSON()
	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(m)
	}
}

func BenchmarkUnmarshalList20Proto(b *testing.B) {
	data, _ := proto.Marshal(list20PB())
	for i := 0; i < b.N; i++ {
		var m pb.ListImagesResponse
		_ = proto.Unmarshal(data, &m)
	}
}

func BenchmarkUnmarshalList20JSON(b *testing.B) {
	data, _ := json.Marshal(list20JSON())
	for i := 0; i < b.N; i++ {
		var m restapi.ListResponse
		_ = json.Unmarshal(data, &m)
	}
}
